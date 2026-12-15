// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisord_test

import (
	"context"
	"errors"
	"io"
	"net"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cosi-project/runtime/pkg/resource"
	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/cosi-project/runtime/pkg/state"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	"github.com/siderolabs/talos/internal/app/hypervisord"
	"github.com/siderolabs/talos/internal/pkg/libvirt/domain"
	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
)

// fakeDaemon is a QEMU daemon which echoes what it is sent, reached over a loopback socket so that
// a relay can half close it the way it does a real one.
type fakeDaemon struct {
	listener net.Listener

	mu    sync.Mutex
	dials int
}

func newFakeDaemon(t *testing.T) *fakeDaemon {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	daemon := &fakeDaemon{listener: listener}

	var served sync.WaitGroup

	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			served.Go(func() {
				defer conn.Close() //nolint:errcheck

				io.Copy(conn, conn) //nolint:errcheck

				conn.(*net.TCPConn).CloseWrite() //nolint:errcheck
			})
		}
	}()

	t.Cleanup(func() {
		require.NoError(t, listener.Close())
		served.Wait()
	})

	return daemon
}

func (d *fakeDaemon) dial(ctx context.Context) (net.Conn, error) {
	d.mu.Lock()
	d.dials++
	d.mu.Unlock()

	return (&net.Dialer{}).DialContext(ctx, "tcp", d.listener.Addr().String())
}

func (d *fakeDaemon) dialCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.dials
}

// migrate calls Migrate and follows it to its end: the error is the one the migration ends with.
func migrate(ctx context.Context, c machine.HypervisorServiceClient, request *machine.VirtualMachineMigrateRequest) error {
	stream, err := c.Migrate(ctx, request)
	if err != nil {
		return err
	}

	for {
		if _, err = stream.Recv(); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}

			return err
		}
	}
}

// migrationClient is the domain client a migration talks to: it records what it was asked to do
// and fails as told.
type migrationClient struct {
	domain.Client

	mu       sync.Mutex
	domains  []domain.Domain
	identity domain.Domain
	options  domain.MigrateOptions
	calls    int
	err      error
	closed   bool

	// entered is closed once Migrate is called, and Migrate then waits for block to be closed.
	entered chan struct{}
	block   chan struct{}

	// during runs inside Migrate, once the options are recorded, which is when libvirt would use the
	// sockets the options name. What it returns is what Migrate returns, when it fails.
	during func(domain.MigrateOptions) error

	// job and completed are the statistics libvirt reports of the job running and of the last one
	// which completed, info the state of the domain.
	job, completed domain.JobStats
	info           domain.Info

	// unblocked guards the closing of block.
	unblocked sync.Once

	// abort answers AbortMigration, aborts counts its calls.
	abort  func() error
	aborts int

	// created and createdXML are what CreatePaused was given, createErr what it answers. removed are the domains Remove was
	// given, removeErr what it answers. A domain created is listed until it is removed.
	created              []domain.Domain
	createdXML           string
	createErr, removeErr error
	removed              []domain.Domain
}

func (c *migrationClient) CreatePaused(d domain.Domain, definition string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.createErr != nil {
		return c.createErr
	}

	c.created = append(c.created, d)
	c.createdXML = definition
	c.domains = append(c.domains, d)

	return nil
}

func (c *migrationClient) Remove(d domain.Domain) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.removed = append(c.removed, d)

	if c.removeErr != nil {
		return c.removeErr
	}

	c.domains = slices.DeleteFunc(c.domains, func(other domain.Domain) bool { return other.Name == d.Name })

	return nil
}

func (c *migrationClient) Migrate(d domain.Domain, options domain.MigrateOptions) error {
	c.mu.Lock()

	c.calls++
	c.identity = d
	c.options = options

	entered, block, during := c.entered, c.block, c.during

	c.mu.Unlock()

	if during != nil {
		if err := during(options); err != nil {
			return err
		}
	}

	if entered != nil {
		close(entered)
	}

	if block != nil {
		<-block
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	return c.err
}

// unblock ends the wait of Migrate, which then returns err.
func (c *migrationClient) unblock(err error) {
	c.mu.Lock()
	if err != nil && c.err == nil {
		c.err = err
	}
	c.mu.Unlock()

	c.unblocked.Do(func() { close(c.block) })
}

func (c *migrationClient) setJob(job domain.JobStats) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.job = job
}

func (c *migrationClient) JobStats(domain.Domain) (domain.JobStats, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.job, nil
}

func (c *migrationClient) CompletedJobStats(domain.Domain) (domain.JobStats, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.completed, nil
}

func (c *migrationClient) Info(domain.Domain) (domain.Info, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.info, nil
}

func (c *migrationClient) AbortMigration(d domain.Domain) error {
	c.mu.Lock()
	c.aborts++
	c.identity = d
	abort := c.abort
	c.mu.Unlock()

	if abort != nil {
		return abort()
	}

	return nil
}

func (c *migrationClient) Domains() ([]domain.Domain, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.domains, nil
}

func (c *migrationClient) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.closed = true
}

// handedOverState plays the controller which projects power overrides into the domain spec: once
// an override says migrated, the domain spec carries it.
type handedOverState struct {
	state.State
}

func (s *handedOverState) Modify(ctx context.Context, res resource.Resource, update func(resource.Resource) error, options ...state.UpdateOption) error {
	if err := s.State.Modify(ctx, res, update, options...); err != nil {
		return err
	}

	return s.project(ctx, res.Metadata().ID())
}

func (s *handedOverState) Update(ctx context.Context, res resource.Resource, options ...state.UpdateOption) error {
	if err := s.State.Update(ctx, res, options...); err != nil {
		return err
	}

	return s.project(ctx, res.Metadata().ID())
}

func (s *handedOverState) Create(ctx context.Context, res resource.Resource, options ...state.CreateOption) error {
	if err := s.State.Create(ctx, res, options...); err != nil {
		return err
	}

	return s.project(ctx, res.Metadata().ID())
}

// project carries a migrated override into the domain spec, once there is one.
func (s *handedOverState) project(ctx context.Context, name string) error {
	override, err := safe.StateGetByID[*hypervisor.VirtualMachinePowerOverride](ctx, s.State, name)
	if err != nil || override.TypedSpec().PowerState != hypervisorhelpers.PowerStateMigrated.String() {
		return nil //nolint:nilerr
	}

	_, err = safe.StateUpdateWithConflicts(ctx, s.State,
		hypervisor.NewVirtualMachineDomainSpec(hypervisor.NamespaceName, name).Metadata(),
		func(spec *hypervisor.VirtualMachineDomainSpec) error {
			spec.TypedSpec().PowerState = hypervisorhelpers.PowerStateMigrated.String()

			return nil
		})

	return err
}

// setOverride puts a power override in place, as an earlier request would have.
func setOverride(t *testing.T, st state.State, power string) {
	t.Helper()

	override := hypervisor.NewVirtualMachinePowerOverride(hypervisor.NamespaceName, "vm1")
	override.TypedSpec().PowerState = power
	require.NoError(t, st.Create(t.Context(), override))
}

func TestMigrateIncomingArguments(t *testing.T) {
	t.Parallel()

	st := setup(t)
	daemon := newFakeDaemon(t)
	connector := hypervisord.WithMigrationConnector(nil, daemon.dial)
	c := powerClient(t, st, nil, connector)

	for name, test := range map[string]struct {
		request *machine.VirtualMachineMigrateIncomingRequest
		client  machine.HypervisorServiceClient
		code    codes.Code
	}{
		"no name":     {request: &machine.VirtualMachineMigrateIncomingRequest{SourceAddress: "192.0.2.1"}, client: c, code: codes.InvalidArgument},
		"no source":   {request: &machine.VirtualMachineMigrateIncomingRequest{Name: "vm1"}, client: c, code: codes.InvalidArgument},
		"bad source":  {request: &machine.VirtualMachineMigrateIncomingRequest{Name: "vm1", SourceAddress: "not-an-address"}, client: c, code: codes.InvalidArgument},
		"source port": {request: &machine.VirtualMachineMigrateIncomingRequest{Name: "vm1", SourceAddress: "192.0.2.1:16509"}, client: c, code: codes.InvalidArgument},
		"no connector": {
			request: &machine.VirtualMachineMigrateIncomingRequest{Name: "vm1", SourceAddress: "192.0.2.1"},
			client:  powerClient(t, st, nil),
			code:    codes.Unimplemented,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := test.client.MigrateIncoming(t.Context(), test.request)
			require.Equal(t, test.code, status.Code(err), err)
			require.Empty(t, overridePower(t, st, "vm1"), "a refused request writes nothing")
		})
	}
}

// incomingTunnel is what a destination host hands out for a migration: where its tunnel listens,
// the certificate it presents, and the token it wants.
type incomingTunnel struct {
	port        int
	certificate []byte
	token       []byte
}

// openIncoming asks a host to take a virtual machine over and returns the tunnel the source host
// reaches it through. The window is closed with the test.
func openIncoming(t *testing.T, c machine.HypervisorServiceClient, source string) incomingTunnel {
	t.Helper()

	return openIncomingFor(t, c, source, false)
}

func openIncomingFor(t *testing.T, c machine.HypervisorServiceClient, source string, offline bool) incomingTunnel {
	t.Helper()

	response, err := c.MigrateIncoming(t.Context(), &machine.VirtualMachineMigrateIncomingRequest{Name: "vm1", SourceAddress: source, Offline: offline})
	require.NoError(t, err)
	require.NotZero(t, response.GetPort())

	t.Cleanup(func() {
		_, endErr := c.MigrateEnd(context.WithoutCancel(t.Context()), &machine.VirtualMachineMigrateEndRequest{Name: "vm1"})
		require.NoError(t, endErr)
	})

	return incomingTunnel{port: int(response.GetPort()), certificate: response.GetCertificate(), token: response.GetToken()}
}

// A host which declares nothing about a virtual machine can still be told to receive it.
func TestMigrateIncomingWritesTheOverrideWithoutASpec(t *testing.T) {
	t.Parallel()

	st := setup(t)
	c := powerClient(t, st, nil, hypervisord.WithMigrationConnector(nil, newFakeDaemon(t).dial))

	openIncoming(t, c, "192.0.2.1")
	require.Equal(t, hypervisorhelpers.PowerStateIncoming.String(), overridePower(t, st, "vm1"))
}

func TestMigrateIncomingRefusesADeclaredVirtualMachine(t *testing.T) {
	t.Parallel()

	st := setup(t)
	addVM(t, st, false, "running")
	c := powerClient(t, st, nil, hypervisord.WithMigrationConnector(nil, newFakeDaemon(t).dial))

	_, err := c.MigrateIncoming(t.Context(), &machine.VirtualMachineMigrateIncomingRequest{Name: "vm1", SourceAddress: "192.0.2.1"})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), err)
	require.Empty(t, overridePower(t, st, "vm1"))

	// One which is only waiting for the migration it was prepared for may be prepared again.
	setOverride(t, st, hypervisorhelpers.PowerStateIncoming.String())

	openIncoming(t, c, "192.0.2.1")
	require.Equal(t, hypervisorhelpers.PowerStateIncoming.String(), overridePower(t, st, "vm1"))

	// Another override says the virtual machine is doing something else.
	other := setup(t)
	addVM(t, other, false, "stopped")
	setOverride(t, other, "running")
	c = powerClient(t, other, nil, hypervisord.WithMigrationConnector(nil, newFakeDaemon(t).dial))

	_, err = c.MigrateIncoming(t.Context(), &machine.VirtualMachineMigrateIncomingRequest{Name: "vm1", SourceAddress: "192.0.2.1"})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), err)
	require.Equal(t, "running", overridePower(t, other, "vm1"))
}

func TestMigrateEndDropsTheIncomingOverrideAndClosesThePort(t *testing.T) {
	t.Parallel()

	st := setup(t)
	base := shortTempDir(t)
	c := powerClient(t, st, nil, hypervisord.WithMigrationConnector(nil, newFakeDaemon(t).dial), hypervisord.WithMigrationDirectory(base))

	tunnel := openIncoming(t, c, "127.0.0.1")
	require.Equal(t, hypervisorhelpers.PowerStateIncoming.String(), overridePower(t, st, "vm1"))
	require.DirExists(t, filepath.Join(base, "vm1"))

	conn, err := dialPort(t, tunnel.port)
	require.NoError(t, err)
	require.NoError(t, conn.Close())

	_, err = c.MigrateEnd(t.Context(), &machine.VirtualMachineMigrateEndRequest{Name: "vm1"})
	require.NoError(t, err)
	require.Empty(t, overridePower(t, st, "vm1"))

	_, err = dialPort(t, tunnel.port)
	require.Error(t, err, "the port is closed with the migration")
	require.NoDirExists(t, filepath.Join(base, "vm1"), "the directory goes with the migration")

	// ending a migration which is over is not an error
	_, err = c.MigrateEnd(t.Context(), &machine.VirtualMachineMigrateEndRequest{Name: "vm1"})
	require.NoError(t, err)
}

// The incoming override is dropped whether or not the destination declares the virtual machine: the
// document it declares says stopped, so nothing starts.
func TestMigrateEndDropsTheIncomingOverrideOfADeclaredVirtualMachine(t *testing.T) {
	t.Parallel()

	st := setup(t)
	addVM(t, st, false, "stopped")
	setOverride(t, st, hypervisorhelpers.PowerStateIncoming.String())
	c := powerClient(t, st, nil, hypervisord.WithMigrationConnector(nil, newFakeDaemon(t).dial))

	_, err := c.MigrateEnd(t.Context(), &machine.VirtualMachineMigrateEndRequest{Name: "vm1"})
	require.NoError(t, err)
	require.Empty(t, overridePower(t, st, "vm1"))
}

func TestMigrateEndLeavesAnOperatorOverride(t *testing.T) {
	t.Parallel()

	st := setup(t)
	addVM(t, st, false, "running")
	setOverride(t, st, "stopped")
	c := powerClient(t, st, nil, hypervisord.WithMigrationConnector(nil, newFakeDaemon(t).dial))

	_, err := c.MigrateEnd(t.Context(), &machine.VirtualMachineMigrateEndRequest{Name: "vm1"})
	require.NoError(t, err)
	require.Equal(t, "stopped", overridePower(t, st, "vm1"), "an override a migration did not set is not its to drop")
}

func TestMigrateEndDropsAnyOverrideOfAVirtualMachineWhichLeft(t *testing.T) {
	t.Parallel()

	st := setup(t)
	setOverride(t, st, "stopped")
	c := powerClient(t, st, nil, hypervisord.WithMigrationConnector(nil, newFakeDaemon(t).dial))

	_, err := c.MigrateEnd(t.Context(), &machine.VirtualMachineMigrateEndRequest{Name: "vm1"})
	require.NoError(t, err)
	require.Empty(t, overridePower(t, st, "vm1"), "nothing is declared here for it to override")
}

func TestMigrateEndArguments(t *testing.T) {
	t.Parallel()

	c := powerClient(t, setup(t), nil)

	for _, name := range []string{"", "../vm", "a/b", "vm 1"} {
		_, err := c.MigrateEnd(t.Context(), &machine.VirtualMachineMigrateEndRequest{Name: name})
		require.Equal(t, codes.InvalidArgument, status.Code(err), "%q: %v", name, err)
	}
}

// The migrated override is what keeps the source from starting a guest which left: it stays while the
// virtual machine is declared there, and goes once it is not.
func TestMigrateEndDropsTheMigratedOverrideOnlyOnceUndeclared(t *testing.T) {
	t.Parallel()

	st := readyToMigrate(t)
	base := shortTempDir(t)
	c := migrateClient(t, st, &migrationClient{}, &migrationClient{}, hypervisord.WithMigrationDirectory(base))

	err := migrate(t.Context(), c, migrateTo(t, "vm1"))
	require.NoError(t, err)
	require.Equal(t, hypervisorhelpers.PowerStateMigrated.String(), overridePower(t, st, "vm1"))

	_, err = c.MigrateEnd(t.Context(), &machine.VirtualMachineMigrateEndRequest{Name: "vm1"})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), err)
	require.Equal(t, hypervisorhelpers.PowerStateMigrated.String(), overridePower(t, st, "vm1"))

	require.NoError(t, st.Destroy(t.Context(), hypervisor.NewVirtualMachineSpec(hypervisor.NamespaceName, "vm1").Metadata()))

	_, err = c.MigrateEnd(t.Context(), &machine.VirtualMachineMigrateEndRequest{Name: "vm1"})
	require.NoError(t, err)
	require.Empty(t, overridePower(t, st, "vm1"))
	require.NoDirExists(t, filepath.Join(base, "vm1"))

	_, err = c.MigrateEnd(t.Context(), &machine.VirtualMachineMigrateEndRequest{Name: "vm1"})
	require.NoError(t, err, "ending it again changes nothing")
}

// roundTrip sends a message through a relayed connection and reads the echo back. A connection the
// relay closed reads end of file instead.
func roundTrip(conn net.Conn, message string) (string, error) {
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return "", err
	}

	if _, err := conn.Write([]byte(message)); err != nil {
		return "", err
	}

	reply := make([]byte, len(message))
	_, err := io.ReadFull(conn, reply)

	return string(reply), err
}

// readyToMigrate declares a running, ready virtual machine whose domain spec follows its override.
func readyToMigrate(t *testing.T) state.State {
	t.Helper()

	st := setup(t)
	addVM(t, st, false, "running")
	declare(t, st, hypervisorhelpers.PowerStateRunning, "vm1")
	createReadyRebootStatus(t, st)

	return &handedOverState{State: st}
}

func migrateClient(t *testing.T, st state.State, migrations, domains *migrationClient, extra ...hypervisord.ServiceOption) machine.HypervisorServiceClient {
	t.Helper()

	open := func(client *migrationClient) func(context.Context) (domain.Client, error) {
		return func(context.Context) (domain.Client, error) { return client, nil }
	}

	return powerClient(t, st, open(domains),
		append([]hypervisord.ServiceOption{hypervisord.WithMigrationConnector(open(migrations), newFakeDaemon(t).dial)}, extra...)...)
}

func TestMigrateArguments(t *testing.T) {
	t.Parallel()

	st := readyToMigrate(t)
	migrations := &migrationClient{}
	c := migrateClient(t, st, migrations, &migrationClient{})

	for name, request := range map[string]*machine.VirtualMachineMigrateRequest{
		"no name":             {DestinationAddress: "192.0.2.2", DestinationPort: 16509, DestinationCertificate: testCertificate(t), Token: testToken},
		"no destination":      {Name: "vm1", DestinationPort: 16509, DestinationCertificate: testCertificate(t), Token: testToken},
		"bad destination":     {Name: "vm1", DestinationAddress: "host.example", DestinationPort: 16509, DestinationCertificate: testCertificate(t), Token: testToken},
		"destination as host": {Name: "vm1", DestinationAddress: "192.0.2.2:16509", DestinationPort: 16509, DestinationCertificate: testCertificate(t), Token: testToken},
		"no port":             {Name: "vm1", DestinationAddress: "192.0.2.2"},
		"port out of range":   {Name: "vm1", DestinationAddress: "192.0.2.2", DestinationPort: 65536, DestinationCertificate: testCertificate(t), Token: testToken},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			err := migrate(t.Context(), c, request)
			require.Equal(t, codes.InvalidArgument, status.Code(err), err)
		})
	}

	err := migrate(t.Context(), powerClient(t, st, nil), &machine.VirtualMachineMigrateRequest{
		Name: "vm1", DestinationAddress: "192.0.2.2", DestinationPort: 16509, DestinationCertificate: testCertificate(t), Token: testToken,
	})
	require.Equal(t, codes.Unimplemented, status.Code(err), err)

	require.Zero(t, migrations.calls)
	require.Empty(t, overridePower(t, st, "vm1"), "a refused request writes nothing")
}

func TestMigrateRefusesAVirtualMachineWhichIsNotReady(t *testing.T) {
	t.Parallel()

	st := setup(t)
	addVM(t, st, false, "running")
	declare(t, st, hypervisorhelpers.PowerStateRunning, "vm1")

	migrations := &migrationClient{}
	c := migrateClient(t, &handedOverState{State: st}, migrations, &migrationClient{})

	err := migrate(t.Context(), c, migrateTo(t, "vm1"))
	require.Equal(t, codes.FailedPrecondition, status.Code(err), err)
	require.Zero(t, migrations.calls)
	require.Empty(t, overridePower(t, st, "vm1"))

	err = migrate(t.Context(), c, migrateTo(t, "other"))
	require.Equal(t, codes.NotFound, status.Code(err), err)
}

func TestMigrateCallsTheDaemonWithTheSocketsOfTheTunnel(t *testing.T) {
	t.Parallel()

	for name, unsafe := range map[string]bool{"safe": false, "unsafe": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			st := readyToMigrate(t)
			migrations := &migrationClient{}
			base := shortTempDir(t)
			c := migrateClient(t, st, migrations, &migrationClient{}, hypervisord.WithMigrationDirectory(base))

			err := migrate(t.Context(), c, &machine.VirtualMachineMigrateRequest{
				Name: "vm1", DestinationAddress: "192.0.2.2", DestinationPort: 16509, DestinationCertificate: testCertificate(t), Token: testToken, AllowUnsafe: unsafe,
			})
			require.NoError(t, err)

			require.Equal(t, 1, migrations.calls)
			require.Equal(t, domain.MigrateOptions{
				DestinationURI: "qemu+unix:///system?socket=" + base + "/vm1/driver.sock",
				MigrationURI:   "unix://" + base + "/vm1/qemu.sock",
				DisksURI:       "unix://" + base + "/vm1/nbd.sock",
				AllowUnsafe:    unsafe,
			}, migrations.options)
			require.Equal(t, "vm1", migrations.identity.Name)
			require.Equal(t, domain.UUID(uuid.MustParse(machineUUID), "vm1"), migrations.identity.UUID)
			require.True(t, migrations.closed)

			// The domain is gone from this host: the override which says so stays.
			require.Equal(t, hypervisorhelpers.PowerStateMigrated.String(), overridePower(t, st, "vm1"))
			require.NoDirExists(t, filepath.Join(base, "vm1"))
		})
	}
}

func TestMigrateFailureOfADomainStillHereRestoresTheOverride(t *testing.T) {
	t.Parallel()

	for name, previous := range map[string]string{"no override": "", "running override": "running"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			st := readyToMigrate(t)
			if previous != "" {
				// The ready status was made for the effective generation with no override: derive it again.
				setOverride(t, st, previous)
				refreshReadiness(t, st)
			}

			migrations := &migrationClient{err: errors.New("destination refused")}
			domains := &migrationClient{domains: []domain.Domain{{Name: "vm1"}}}
			c := migrateClient(t, st, migrations, domains)

			err := migrate(t.Context(), c, migrateTo(t, "vm1"))
			require.Equal(t, codes.Aborted, status.Code(err), err)
			require.ErrorContains(t, err, "destination refused")
			require.Equal(t, 1, migrations.calls)
			require.True(t, domains.closed, "the check ran in a session of its own, which was closed")

			require.Equal(t, previous, overridePower(t, st, "vm1"), "the controller gets the domain back")
		})
	}
}

// refreshReadiness publishes the readiness of the effective generation again, after the overrides
// changed it.
func refreshReadiness(t *testing.T, st state.State) {
	t.Helper()

	spec, err := safe.StateGetByID[*hypervisor.VirtualMachineSpec](t.Context(), st, "vm1")
	require.NoError(t, err)

	override, err := safe.StateGetByID[*hypervisor.VirtualMachinePowerOverride](t.Context(), st, "vm1")
	if !state.IsNotFoundError(err) {
		require.NoError(t, err)
	}

	generation := hypervisor.VirtualMachineEffectiveGeneration(spec, override)

	domainSpec, err := safe.StateUpdateWithConflicts(t.Context(), st,
		hypervisor.NewVirtualMachineDomainSpec(hypervisor.NamespaceName, "vm1").Metadata(),
		func(res *hypervisor.VirtualMachineDomainSpec) error {
			res.TypedSpec().ObservedGeneration = generation

			return nil
		})
	require.NoError(t, err)

	_, err = safe.StateUpdateWithConflicts(t.Context(), st,
		hypervisor.NewVirtualMachineStatus(hypervisor.NamespaceName, "vm1").Metadata(),
		func(res *hypervisor.VirtualMachineStatus) error {
			res.TypedSpec().ObservedGeneration = hypervisor.VirtualMachineStatusGeneration(generation, domainSpec)

			return nil
		})
	require.NoError(t, err)
}

func TestMigrateFailureOfAGoneDomainKeepsTheMigratedOverride(t *testing.T) {
	t.Parallel()

	st := readyToMigrate(t)
	migrations := &migrationClient{err: errors.New("connection to the daemon lost")}
	c := migrateClient(t, st, migrations, &migrationClient{})

	err := migrate(t.Context(), c, migrateTo(t, "vm1"))
	require.Equal(t, codes.Unknown, status.Code(err), err)
	require.ErrorContains(t, err, "no longer on this host")
	require.Equal(t, hypervisorhelpers.PowerStateMigrated.String(), overridePower(t, st, "vm1"),
		"this host must not start a guest which may be running on the destination")
}

func TestMigrateConnectFailureRestoresTheOverride(t *testing.T) {
	t.Parallel()

	st := readyToMigrate(t)
	listener := hypervisord.WithMigrationConnector(
		func(context.Context) (domain.Client, error) { return nil, errors.New("daemon unreachable") },
		newFakeDaemon(t).dial,
	)
	c := powerClient(t, st, nil, listener)

	err := migrate(t.Context(), c, migrateTo(t, "vm1"))
	require.Equal(t, codes.Unavailable, status.Code(err), err)
	require.Empty(t, overridePower(t, st, "vm1"))
}

// rpcEnds tells when the server is done with a call, which it is once the caller went away.
type rpcEnds struct {
	ended chan struct{}
}

func (*rpcEnds) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }

func (h *rpcEnds) HandleRPC(_ context.Context, s stats.RPCStats) {
	if _, ok := s.(*stats.End); ok {
		close(h.ended)
	}
}

func (*rpcEnds) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }

func (*rpcEnds) HandleConn(context.Context, stats.ConnStats) {}

// A caller which went away before the migration started gets none started, and the controller gets
// the domain back.
func TestMigrateStartsNothingForACallerWhichWentAway(t *testing.T) {
	t.Parallel()

	st := readyToMigrate(t)
	migrations := &migrationClient{}
	reached, release := make(chan struct{}), make(chan struct{})
	rpc := &rpcEnds{ended: make(chan struct{})}

	open := func(context.Context) (domain.Client, error) {
		close(reached)
		<-release

		return migrations, nil
	}

	c := powerClientWith(t, st, nil, []grpc.ServerOption{grpc.StatsHandler(rpc)},
		hypervisord.WithMigrationConnector(open, newFakeDaemon(t).dial))

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)

	go func() { done <- migrate(ctx, c, migrateTo(t, "vm1")) }()

	<-reached
	cancel()
	require.Equal(t, codes.Canceled, status.Code(<-done))

	// the server sees the cancel when it is done with the call
	<-rpc.ended
	close(release)

	spec := awaitPhase(t, st, hypervisorhelpers.VirtualMachineMigrationPhaseFailed)
	require.Contains(t, spec.Error, "context canceled")
	require.Empty(t, overridePower(t, st, "vm1"), "the override is put back")

	migrations.mu.Lock()
	defer migrations.mu.Unlock()

	require.Zero(t, migrations.calls, "no migration started")
}

// A migration holds back its own virtual machine only: another one starts and stops meanwhile.
func TestMigrateDoesNotBlockAnotherVirtualMachine(t *testing.T) {
	t.Parallel()

	st := readyToMigrate(t)

	other := hypervisor.NewVirtualMachineSpec(hypervisor.NamespaceName, "vm2")
	other.TypedSpec().PowerState = "stopped"
	createVM(t, st, other)

	c, _, done := abortableMigration(t, st)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	_, err := c.Start(ctx, &machine.VirtualMachineStartRequest{Name: "vm2"})
	require.NoError(t, err)
	require.Equal(t, "running", overridePower(t, st, "vm2"))

	_, err = c.Stop(ctx, &machine.VirtualMachineStopRequest{Name: "vm2"})
	require.NoError(t, err)
	require.Equal(t, "stopped", overridePower(t, st, "vm2"))

	require.Equal(t, hypervisorhelpers.PowerStateMigrated.String(), overridePower(t, st, "vm1"), "the migration is still under way")

	_, err = c.MigrateAbort(ctx, &machine.VirtualMachineMigrateAbortRequest{Name: "vm1"})
	require.NoError(t, err)
	require.Equal(t, codes.Aborted, status.Code(<-done))
}

func TestMigrateCarriesBandwidthAndDowntime(t *testing.T) {
	t.Parallel()

	st := readyToMigrate(t)
	migrations := &migrationClient{}
	base := shortTempDir(t)
	c := migrateClient(t, st, migrations, &migrationClient{}, hypervisord.WithMigrationDirectory(base))

	err := migrate(t.Context(), c, &machine.VirtualMachineMigrateRequest{
		Name: "vm1", DestinationAddress: "192.0.2.2", DestinationPort: 16509, DestinationCertificate: testCertificate(t), Token: testToken, BandwidthMibPerSecond: 200, MaxDowntimeMs: 150,
	})
	require.NoError(t, err)

	require.Equal(t, domain.MigrateOptions{
		DestinationURI:        "qemu+unix:///system?socket=" + base + "/vm1/driver.sock",
		MigrationURI:          "unix://" + base + "/vm1/qemu.sock",
		DisksURI:              "unix://" + base + "/vm1/nbd.sock",
		BandwidthMiBPerSecond: 200,
		MaxDowntimeMs:         150,
	}, migrations.options)
}

// abortableMigration starts a Migrate which stays inside the daemon until it is aborted, and
// returns the clients, the result of that call, and a way to wait until the daemon is reached.
func abortableMigration(t *testing.T, st state.State) (machine.HypervisorServiceClient, *migrationClient, <-chan error) {
	t.Helper()

	release := make(chan struct{})
	migrations := &migrationClient{entered: make(chan struct{}), block: release}
	domains := &migrationClient{domains: []domain.Domain{{Name: "vm1"}}}

	// The abort makes the running migration fail, as libvirt does.
	domains.abort = func() error {
		migrations.mu.Lock()
		migrations.err = errors.New("migration job aborted")
		migrations.mu.Unlock()

		close(release)

		return nil
	}

	c := migrateClient(t, st, migrations, domains)
	done := make(chan error, 1)

	go func() {
		err := migrate(t.Context(), c, migrateTo(t, "vm1"))
		done <- err
	}()

	select {
	case <-migrations.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the migration did not start")
	}

	return c, domains, done
}

// MigrateAbort works while Migrate holds the lock of the virtual machine, and the migration it aborts gives the
// domain back to the controller.
func TestMigrateAbortDoesNotNeedTheVirtualMachineLock(t *testing.T) {
	t.Parallel()

	st := readyToMigrate(t)
	c, domains, done := abortableMigration(t, st)

	require.Equal(t, hypervisorhelpers.PowerStateMigrated.String(), overridePower(t, st, "vm1"), "the migration is under way")

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	_, err := c.MigrateAbort(ctx, &machine.VirtualMachineMigrateAbortRequest{Name: "vm1"})
	require.NoError(t, err)

	err = <-done
	require.Equal(t, codes.Aborted, status.Code(err), err)
	require.ErrorContains(t, err, "migration job aborted")

	domains.mu.Lock()
	defer domains.mu.Unlock()

	require.Equal(t, 1, domains.aborts)
	require.Equal(t, "vm1", domains.identity.Name)
	require.Equal(t, domain.UUID(uuid.MustParse(machineUUID), "vm1"), domains.identity.UUID)
	require.Empty(t, overridePower(t, st, "vm1"), "the controller gets the domain back")
}

func TestMigrateAbortWithoutAMigration(t *testing.T) {
	t.Parallel()

	st := readyToMigrate(t)
	domains := &migrationClient{}
	c := migrateClient(t, st, &migrationClient{}, domains)

	_, err := c.MigrateAbort(t.Context(), &machine.VirtualMachineMigrateAbortRequest{Name: "vm1"})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), err)
	require.Zero(t, domains.aborts, "libvirt is not asked")

	// The migration is over once Migrate returned.
	err = migrate(t.Context(), c, migrateTo(t, "vm1"))
	require.NoError(t, err)

	_, err = c.MigrateAbort(t.Context(), &machine.VirtualMachineMigrateAbortRequest{Name: "vm1"})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), err)
	require.Zero(t, domains.aborts)
}

func TestMigrateAbortArguments(t *testing.T) {
	t.Parallel()

	st := readyToMigrate(t)

	_, err := migrateClient(t, st, &migrationClient{}, &migrationClient{}).MigrateAbort(t.Context(), &machine.VirtualMachineMigrateAbortRequest{})
	require.Equal(t, codes.InvalidArgument, status.Code(err), err)

	_, err = powerClient(t, st, nil).MigrateAbort(t.Context(), &machine.VirtualMachineMigrateAbortRequest{Name: "vm1"})
	require.Equal(t, codes.Unimplemented, status.Code(err), err)
}

func TestMigrateAbortReportsWhatLibvirtSays(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		err  error
		code codes.Code
	}{
		"no job":         {err: domain.ErrNoMigration, code: codes.FailedPrecondition},
		"no such domain": {err: domain.ErrDomainNotRunning, code: codes.FailedPrecondition},
		"other":          {err: errors.New("connection lost"), code: codes.Unknown},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			st := readyToMigrate(t)
			release := make(chan struct{})
			migrations := &migrationClient{entered: make(chan struct{}), block: release}
			domains := &migrationClient{domains: []domain.Domain{{Name: "vm1"}}, abort: func() error { return test.err }}
			c := migrateClient(t, st, migrations, domains)
			done := make(chan error, 1)

			go func() {
				err := migrate(t.Context(), c, migrateTo(t, "vm1"))
				done <- err
			}()

			<-migrations.entered

			_, err := c.MigrateAbort(t.Context(), &machine.VirtualMachineMigrateAbortRequest{Name: "vm1"})
			require.Equal(t, test.code, status.Code(err), err)

			close(release)
			require.NoError(t, <-done, "the migration was not aborted")
		})
	}
}
