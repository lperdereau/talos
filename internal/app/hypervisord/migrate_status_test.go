// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisord_test

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/cosi-project/runtime/pkg/state"
	"github.com/digitalocean/go-libvirt"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/siderolabs/talos/internal/app/hypervisord"
	"github.com/siderolabs/talos/internal/pkg/libvirt/domain"
	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/api/resource/definitions/enums"
	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
)

type migrationSpec = hypervisor.VirtualMachineMigrationStatusSpec

// awaitStatus waits for the migration status of vm1 to be one the condition accepts, and returns it.
func awaitStatus(t *testing.T, st state.State, accept func(migrationSpec) bool) migrationSpec {
	t.Helper()

	events := make(chan state.Event)

	require.NoError(t, st.Watch(t.Context(), hypervisor.NewVirtualMachineMigrationStatus(hypervisor.NamespaceName, "vm1").Metadata(), events))

	for {
		select {
		case <-t.Context().Done():
			t.Fatal("the migration status never was what the test waits for")
		case event := <-events:
			if event.Type != state.Created && event.Type != state.Updated {
				continue
			}

			if res, ok := event.Resource.(*hypervisor.VirtualMachineMigrationStatus); ok && accept(*res.TypedSpec()) {
				return *res.TypedSpec()
			}
		}
	}
}

func awaitPhase(t *testing.T, st state.State, phase hypervisorhelpers.VirtualMachineMigrationPhase) migrationSpec {
	t.Helper()

	return awaitStatus(t, st, func(spec migrationSpec) bool { return spec.Phase == phase })
}

func statusGone(t *testing.T, st state.State) bool {
	t.Helper()

	_, err := st.Get(t.Context(), hypervisor.NewVirtualMachineMigrationStatus(hypervisor.NamespaceName, "vm1").Metadata())

	return state.IsNotFoundError(err)
}

// cutClient is a session of the fake daemon which, as a real one, ends the call it is blocked in
// when its context ends.
type cutClient struct {
	*migrationClient

	ctx context.Context //nolint:containedctx
}

func (c cutClient) Migrate(d domain.Domain, options domain.MigrateOptions) error {
	defer context.AfterFunc(c.ctx, func() { c.unblock(errors.New("the connection to libvirt was closed")) })()

	return c.migrationClient.Migrate(d, options)
}

// runningMigration is a migration which stays inside the daemon until the test ends it.
type runningMigration struct {
	client     machine.HypervisorServiceClient
	migrations *migrationClient
	domains    *migrationClient
	// aborted receives once for each abort libvirt is asked.
	aborted chan struct{}
	done    chan error
	// leave ends the call which started the migration.
	leave context.CancelFunc
}

func startBlocked(t *testing.T, st state.State, clock clockwork.Clock, request *machine.VirtualMachineMigrateRequest, abortError error) *runningMigration {
	t.Helper()

	run := &runningMigration{
		migrations: &migrationClient{entered: make(chan struct{}), block: make(chan struct{})},
		domains:    &migrationClient{domains: []domain.Domain{{Name: "vm1"}}},
		aborted:    make(chan struct{}, 4),
		done:       make(chan error, 1),
	}

	run.domains.abort = func() error {
		run.aborted <- struct{}{}

		if abortError != nil {
			return abortError
		}

		run.migrations.unblock(errors.New("migration job aborted"))

		return nil
	}

	open := func(ctx context.Context) (domain.Client, error) { return cutClient{run.migrations, ctx}, nil }

	run.client = powerClient(t, st, func(context.Context) (domain.Client, error) { return run.domains, nil },
		hypervisord.WithMigrationConnector(open, newFakeDaemon(t).dial), hypervisord.WithMigrationClock(clock))

	ctx, leave := context.WithCancel(t.Context())
	run.leave = leave

	go func() { run.done <- migrate(ctx, run.client, request) }()

	select {
	case <-run.migrations.entered:
	case err := <-run.done:
		t.Fatalf("the migration ended before it started: %v", err)
	}

	return run
}

// tick lets the migration read its statistics once more, a second of the fake clock later.
func tick(t *testing.T, clock *clockwork.FakeClock, elapsed time.Duration) {
	t.Helper()

	require.NoError(t, clock.BlockUntilContext(t.Context(), 1))
	clock.Advance(elapsed)
}

func running(memory domain.MemoryStats) domain.JobStats {
	return domain.JobStats{Type: domain.JobRunning, Memory: memory}
}

func TestMigrateStatusOnTheSourceFollowsTheJob(t *testing.T) {
	t.Parallel()

	clock := clockwork.NewFakeClock()
	st := readyToMigrate(t)
	run := startBlocked(t, st, clock, migrateTo(t, "vm1"), nil)

	spec := awaitPhase(t, st, hypervisorhelpers.VirtualMachineMigrationPhaseMigrating)
	require.Equal(t, hypervisorhelpers.VirtualMachineMigrationRoleSource, spec.Role)
	require.Equal(t, "192.0.2.2", spec.Peer.String())
	require.Equal(t, clock.Now(), spec.Started)

	run.migrations.setJob(domain.JobStats{
		Type:     domain.JobRunning,
		Downtime: 300 * time.Millisecond,
		Memory: domain.MemoryStats{
			DataStats:           domain.DataStats{Total: 1 << 30, Processed: 412 << 20, Remaining: 612 << 20, BytesPerSecond: 380 << 20},
			Iteration:           1,
			DirtyBytesPerSecond: 12 << 20,
		},
		Disk: domain.DataStats{Total: 8 << 30, Processed: 2 << 30, Remaining: 6 << 30, BytesPerSecond: 410 << 20},
	})
	tick(t, clock, time.Second)

	spec = awaitStatus(t, st, func(spec migrationSpec) bool { return spec.Elapsed == time.Second })
	require.Equal(t, hypervisorhelpers.VirtualMachineMigrationPhaseMigrating, spec.Phase)
	require.Equal(t, hypervisor.VirtualMachineMigrationMemorySpec{
		Data:                hypervisor.VirtualMachineMigrationDataSpec{Total: 1 << 30, Processed: 412 << 20, Remaining: 612 << 20, BytesPerSecond: 380 << 20},
		Pass:                1,
		DirtyBytesPerSecond: 12 << 20,
	}, spec.Memory)
	require.Equal(t, hypervisor.VirtualMachineMigrationDataSpec{Total: 8 << 30, Processed: 2 << 30, Remaining: 6 << 30, BytesPerSecond: 2 << 30}, spec.Disks,
		"libvirt reports no rate for the disks, which is the change since the start")
	require.Equal(t, 300*time.Millisecond, spec.Downtime, "the expected downtime while migrating")

	run.migrations.unblock(nil)
	require.NoError(t, <-run.done)

	spec = awaitPhase(t, st, hypervisorhelpers.VirtualMachineMigrationPhaseCompleted)
	require.Equal(t, clock.Now(), spec.Finished)
	require.Equal(t, time.Second, spec.Elapsed)
	require.Zero(t, spec.Memory.Data.Remaining)
	require.Empty(t, spec.Error)
	require.Zero(t, spec.Downtime, "the source has no measurement of the pause")

	// MigrateEnd removes it, once the virtual machine is gone from this host
	require.NoError(t, st.Destroy(t.Context(), hypervisor.NewVirtualMachineSpec(hypervisor.NamespaceName, "vm1").Metadata()))

	_, err := run.client.MigrateEnd(t.Context(), &machine.VirtualMachineMigrateEndRequest{Name: "vm1"})
	require.NoError(t, err)
	require.True(t, statusGone(t, st))
}

func TestMigrateStatusOnTheSourceRecordsTheSettingsApplied(t *testing.T) {
	t.Parallel()

	st := readyToMigrate(t)
	request := migrateTo(t, "vm1")
	request.BandwidthMibPerSecond, request.MaxDowntimeMs = 200, 300

	run := startBlocked(t, st, clockwork.NewFakeClock(), request, nil)

	spec := awaitPhase(t, st, hypervisorhelpers.VirtualMachineMigrationPhaseMigrating)
	require.EqualValues(t, 200, spec.BandwidthMiBPerSecond)
	require.Equal(t, 300*time.Millisecond, spec.MaxDowntime)

	run.migrations.unblock(nil)
	require.NoError(t, <-run.done)
}

func TestMigrateStatusOnTheSourceEndsAccordingToTheOutcome(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		abort    bool
		domains  []domain.Domain
		phase    hypervisorhelpers.VirtualMachineMigrationPhase
		code     codes.Code
		contains string
	}{
		"failed, the guest stayed": {
			domains: []domain.Domain{{Name: "vm1"}}, phase: hypervisorhelpers.VirtualMachineMigrationPhaseFailed,
			code: codes.Aborted, contains: "destination refused",
		},
		"failed, the guest may have left": {
			phase: hypervisorhelpers.VirtualMachineMigrationPhaseFailed, code: codes.Unknown, contains: "may be running on the destination",
		},
		"aborted by the operator": {
			abort: true, domains: []domain.Domain{{Name: "vm1"}}, phase: hypervisorhelpers.VirtualMachineMigrationPhaseAborted,
			code: codes.Aborted, contains: "aborted on request",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			st := readyToMigrate(t)
			run := startBlocked(t, st, clockwork.NewFakeClock(), migrateTo(t, "vm1"), nil)
			run.domains.domains = test.domains

			if test.abort {
				_, err := run.client.MigrateAbort(t.Context(), &machine.VirtualMachineMigrateAbortRequest{Name: "vm1"})
				require.NoError(t, err)
			} else {
				run.migrations.unblock(errors.New("destination refused"))
			}

			err := <-run.done
			require.Equal(t, test.code, status.Code(err), err)

			spec := awaitPhase(t, st, test.phase)
			require.Contains(t, spec.Error, test.contains)
			require.False(t, spec.Finished.IsZero())
		})
	}
}

// The call reports each change of the status, and ends when the migration does.
func TestMigrateStreamsTheProgress(t *testing.T) {
	t.Parallel()

	clock := clockwork.NewFakeClock()
	st := readyToMigrate(t)
	migrations := &migrationClient{entered: make(chan struct{}), block: make(chan struct{})}
	c := migrateClient(t, st, migrations, &migrationClient{}, hypervisord.WithMigrationClock(clock))

	stream, err := c.Migrate(t.Context(), migrateTo(t, "vm1"))
	require.NoError(t, err)

	first, err := stream.Recv()
	require.NoError(t, err)
	require.Contains(t, []enums.HypervisorhelpersVirtualMachineMigrationPhase{
		enums.HypervisorhelpersVirtualMachineMigrationPhase_VIRTUAL_MACHINE_MIGRATION_PHASE_PREPARING,
		enums.HypervisorhelpersVirtualMachineMigrationPhase_VIRTUAL_MACHINE_MIGRATION_PHASE_MIGRATING,
	}, first.GetPhase())

	<-migrations.entered
	migrations.setJob(running(domain.MemoryStats{Total: 1 << 30, Processed: 100 << 20, Remaining: 924 << 20, BytesPerSecond: 50 << 20, Iteration: 2}))
	tick(t, clock, 2*time.Second)

	var progress *machine.VirtualMachineMigrateResponse

	for progress.GetMemory().GetProcessed() == 0 {
		progress, err = stream.Recv()
		require.NoError(t, err)
	}

	require.Equal(t, enums.HypervisorhelpersVirtualMachineMigrationPhase_VIRTUAL_MACHINE_MIGRATION_PHASE_MIGRATING, progress.GetPhase())
	require.EqualValues(t, 1<<30, progress.GetMemory().GetTotal())
	require.EqualValues(t, 100<<20, progress.GetMemory().GetProcessed())
	require.EqualValues(t, 924<<20, progress.GetMemory().GetRemaining())
	require.EqualValues(t, 50<<20, progress.GetMemory().GetBytesPerSecond())
	require.EqualValues(t, 2, progress.GetMemoryPass())
	require.Equal(t, 2*time.Second, progress.GetElapsed().AsDuration())

	migrations.unblock(nil)

	var last *machine.VirtualMachineMigrateResponse

	for {
		message, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}

		require.NoError(t, recvErr)

		last = message
	}

	require.Equal(t, enums.HypervisorhelpersVirtualMachineMigrationPhase_VIRTUAL_MACHINE_MIGRATION_PHASE_COMPLETED, last.GetPhase())
}

// A caller which goes away once the migration started does not stop it.
func TestMigrateGoesOnWhenTheCallerLeaves(t *testing.T) {
	t.Parallel()

	st := readyToMigrate(t)
	run := startBlocked(t, st, clockwork.NewFakeClock(), migrateTo(t, "vm1"), nil)

	run.leave()
	require.Equal(t, codes.Canceled, status.Code(<-run.done))

	_, err := run.client.MigrateAbort(t.Context(), &machine.VirtualMachineMigrateAbortRequest{Name: "vm1"})
	require.NoError(t, err, "the migration is still there to be aborted")
	require.Equal(t, 1, len(run.aborted))

	// the abort ends it, and what it ends with is recorded though nobody is there to be told
	spec := awaitPhase(t, st, hypervisorhelpers.VirtualMachineMigrationPhaseAborted)
	require.Equal(t, "aborted on request", spec.Error)
	require.Empty(t, overridePower(t, st, "vm1"), "the override is put back though the caller left")
}

func TestMigrateCompletesWhenTheCallerLeaves(t *testing.T) {
	t.Parallel()

	st := readyToMigrate(t)
	run := startBlocked(t, st, clockwork.NewFakeClock(), migrateTo(t, "vm1"), nil)

	run.leave()
	require.Equal(t, codes.Canceled, status.Code(<-run.done))
	require.Equal(t, hypervisorhelpers.PowerStateMigrated.String(), overridePower(t, st, "vm1"), "the migration is under way")

	run.migrations.unblock(nil)

	awaitPhase(t, st, hypervisorhelpers.VirtualMachineMigrationPhaseCompleted)
	require.Equal(t, 1, run.migrations.calls)
	require.Equal(t, hypervisorhelpers.PowerStateMigrated.String(), overridePower(t, st, "vm1"))
}

func TestMigrateRefusesAVirtualMachineBeingMigrated(t *testing.T) {
	t.Parallel()

	st := readyToMigrate(t)
	run := startBlocked(t, st, clockwork.NewFakeClock(), migrateTo(t, "vm1"), nil)

	err := migrate(t.Context(), run.client, migrateTo(t, "vm1"))
	require.Equal(t, codes.AlreadyExists, status.Code(err), err)

	run.migrations.unblock(nil)
	require.NoError(t, <-run.done)
	awaitPhase(t, st, hypervisorhelpers.VirtualMachineMigrationPhaseCompleted)

	require.Equal(t, 1, run.migrations.calls, "the second call started nothing")
}

func TestMigrateRefusesNegativeTimeouts(t *testing.T) {
	t.Parallel()

	c := migrateClient(t, readyToMigrate(t), &migrationClient{}, &migrationClient{})

	for name, change := range map[string]func(*machine.VirtualMachineMigrateRequest){
		"progress":   func(r *machine.VirtualMachineMigrateRequest) { r.ProgressTimeout = durationpb.New(-time.Second) },
		"completion": func(r *machine.VirtualMachineMigrateRequest) { r.CompletionTimeout = durationpb.New(-time.Second) },
	} {
		request := migrateTo(t, "vm1")
		change(request)

		err := migrate(t.Context(), c, request)
		require.Equal(t, codes.InvalidArgument, status.Code(err), "%s: %v", name, err)
	}
}

func TestMigrateAbortsWhenTheProgressStops(t *testing.T) {
	t.Parallel()

	clock := clockwork.NewFakeClock()
	st := readyToMigrate(t)
	request := migrateTo(t, "vm1")
	request.ProgressTimeout = durationpb.New(30 * time.Second)

	run := startBlocked(t, st, clock, request, nil)
	memory := func(processed uint64) domain.JobStats {
		return running(domain.MemoryStats{Total: 1 << 30, Processed: processed})
	}

	// what is transferred restarts the count: 20s without anything, then something, then 29s
	run.migrations.setJob(memory(0))
	tick(t, clock, 20*time.Second)
	awaitStatus(t, st, func(spec migrationSpec) bool { return spec.Elapsed == 20*time.Second })

	run.migrations.setJob(memory(100))
	tick(t, clock, 5*time.Second)
	awaitStatus(t, st, func(spec migrationSpec) bool {
		return spec.Elapsed == 25*time.Second && spec.Memory.Data.Processed == 100
	})

	tick(t, clock, 29*time.Second)
	awaitStatus(t, st, func(spec migrationSpec) bool { return spec.Elapsed == 54*time.Second })
	require.Zero(t, len(run.aborted), "29 seconds without progress is within the timeout")

	tick(t, clock, time.Second)
	<-run.aborted

	require.Equal(t, codes.Aborted, status.Code(<-run.done))

	spec := awaitPhase(t, st, hypervisorhelpers.VirtualMachineMigrationPhaseAborted)
	require.Equal(t, "nothing was transferred for 30s", spec.Error)
}

func TestMigrateAbortsWhenItLastsLongerThanItsData(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		completion time.Duration
		total      uint64
		limit      time.Duration
		reason     string
	}{
		"default, per GiB": {total: 2 << 30, limit: 300 * time.Second, reason: "the migration did not complete within 5m0s"},
		"asked for":        {completion: time.Minute, total: 100 << 30, limit: time.Minute, reason: "the migration did not complete within 1m0s"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			clock := clockwork.NewFakeClock()
			st := readyToMigrate(t)
			request := migrateTo(t, "vm1")
			request.CompletionTimeout = durationpb.New(test.completion)

			run := startBlocked(t, st, clock, request, nil)
			memory := func(processed uint64) domain.JobStats {
				return running(domain.MemoryStats{Total: test.total, Processed: processed})
			}

			// something is transferred all along, so that only the duration is held against it
			run.migrations.setJob(memory(1))
			tick(t, clock, test.limit-time.Second)
			awaitStatus(t, st, func(spec migrationSpec) bool { return spec.Elapsed == test.limit-time.Second })
			require.Zero(t, len(run.aborted))

			run.migrations.setJob(memory(2))
			tick(t, clock, time.Second)
			<-run.aborted

			require.Equal(t, codes.Aborted, status.Code(<-run.done))
			require.Equal(t, test.reason, awaitPhase(t, st, hypervisorhelpers.VirtualMachineMigrationPhaseAborted).Error)
		})
	}
}

// A migration libvirt never has a job for is stuck in the call: with no job to abort, the session
// is what ends it.
func TestMigrateAbortsWhenLibvirtReportsNoJob(t *testing.T) {
	t.Parallel()

	clock := clockwork.NewFakeClock()
	st := readyToMigrate(t)
	run := startBlocked(t, st, clock, migrateTo(t, "vm1"), domain.ErrNoMigration)

	tick(t, clock, time.Minute)
	<-run.aborted

	require.Equal(t, codes.Aborted, status.Code(<-run.done))

	spec := awaitPhase(t, st, hypervisorhelpers.VirtualMachineMigrationPhaseAborted)
	require.Equal(t, "libvirt reports no migration job 1m0s after it was asked for one", spec.Error)
	require.Empty(t, overridePower(t, st, "vm1"), "the guest stayed, and its override is put back")
}

// destination is a host which takes the virtual machine over, and the tunnel the source reaches it by.
type destination struct {
	st      state.State
	client  machine.HypervisorServiceClient
	domains *migrationClient
	tunnel  incomingTunnel
	base    string
}

func newIncoming(t *testing.T, clock clockwork.Clock, domains *migrationClient, options ...hypervisord.ServiceOption) *destination {
	t.Helper()

	return newIncomingFor(t, clock, domains, false, options...)
}

func newIncomingFor(t *testing.T, clock clockwork.Clock, domains *migrationClient, offline bool, options ...hypervisord.ServiceOption) *destination {
	t.Helper()

	host := &destination{st: setup(t), domains: domains, base: shortTempDir(t)}
	require.NoError(t, host.st.Create(t.Context(), newDomainSpec("vm1")))

	host.client = powerClient(t, host.st, func(context.Context) (domain.Client, error) { return domains, nil },
		append([]hypervisord.ServiceOption{
			hypervisord.WithMigrationConnector(nil, newFakeDaemon(t).dial),
			hypervisord.WithMigrationDirectory(host.base),
			hypervisord.WithMigrationClock(clock),
		}, options...)...)
	host.tunnel = openIncomingFor(t, host.client, "127.0.0.1", offline)

	return host
}

// stream opens the memory stream of a migration, and returns it once the destination relays it.
func (h *destination) stream(t *testing.T) net.Conn {
	t.Helper()

	fakeSocket(t, filepath.Join(h.base, "vm1", "qemu.sock"), "qemu:")

	conn, err := (&tls.Dialer{Config: pinned(h.tunnel.certificate)}).DialContext(t.Context(), "tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(h.tunnel.port)))
	require.NoError(t, err)

	_, err = conn.Write(hello(h.tunnel.token, kindMemory))
	require.NoError(t, err)

	greeting := make([]byte, len("qemu:"))
	_, err = io.ReadFull(conn, greeting)
	require.NoError(t, err)

	return conn
}

func TestMigrateStatusOnTheDestination(t *testing.T) {
	t.Parallel()

	domains := &migrationClient{
		domains: []domain.Domain{{Name: "vm1"}},
		info:    domain.Info{State: uint32(libvirt.DomainRunning)},
		completed: domain.JobStats{
			Type: domain.JobCompleted, Elapsed: 21400 * time.Millisecond, Downtime: 74 * time.Millisecond,
			Memory: domain.MemoryStats{DataStats: domain.DataStats{Total: 1 << 30, Processed: 1 << 30}, Iteration: 3},
		},
	}
	host := newIncoming(t, clockwork.NewFakeClock(), domains)

	spec := awaitPhase(t, host.st, hypervisorhelpers.VirtualMachineMigrationPhasePreparing)
	require.Equal(t, hypervisorhelpers.VirtualMachineMigrationRoleDestination, spec.Role)
	require.Equal(t, "127.0.0.1", spec.Peer.String())
	require.False(t, spec.Started.IsZero())

	conn := host.stream(t)

	awaitPhase(t, host.st, hypervisorhelpers.VirtualMachineMigrationPhaseMigrating)

	require.NoError(t, conn.Close())

	spec = awaitPhase(t, host.st, hypervisorhelpers.VirtualMachineMigrationPhaseCompleted)
	require.Equal(t, 74*time.Millisecond, spec.Downtime, "the downtime libvirt measured")
	require.Equal(t, 21400*time.Millisecond, spec.Elapsed)
	require.EqualValues(t, 3, spec.Memory.Pass)
	require.EqualValues(t, 1<<30, spec.Memory.Data.Processed)
	require.False(t, spec.Finished.IsZero())

	_, err := host.client.MigrateEnd(t.Context(), &machine.VirtualMachineMigrateEndRequest{Name: "vm1"})
	require.NoError(t, err)
	require.True(t, statusGone(t, host.st))
}

func TestMigrateStatusOnTheDestinationFailsWithoutARunningDomain(t *testing.T) {
	t.Parallel()

	for name, domains := range map[string]*migrationClient{
		"no domain":     {},
		"paused domain": {domains: []domain.Domain{{Name: "vm1"}}, info: domain.Info{State: uint32(libvirt.DomainPaused)}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			host := newIncoming(t, clockwork.NewFakeClock(), domains)

			require.NoError(t, host.stream(t).Close())

			spec := awaitPhase(t, host.st, hypervisorhelpers.VirtualMachineMigrationPhaseFailed)
			require.Contains(t, spec.Error, "the domain is not running on this host")
			require.Equal(t, hypervisorhelpers.PowerStateIncoming.String(), overridePower(t, host.st, "vm1"), "nothing started there")
		})
	}
}

func TestMigrateStatusOnTheDestinationFailsWhenNoMigrationArrives(t *testing.T) {
	t.Parallel()

	clock := clockwork.NewFakeClock()
	host := newIncoming(t, clock, &migrationClient{}, hypervisord.WithIncomingWindow(15*time.Minute))

	require.NoError(t, clock.BlockUntilContext(t.Context(), 1))
	clock.Advance(15 * time.Minute)

	spec := awaitPhase(t, host.st, hypervisorhelpers.VirtualMachineMigrationPhaseFailed)
	require.Equal(t, "no migration arrived within 15m0s", spec.Error)
	require.Equal(t, hypervisorhelpers.PowerStateIncoming.String(), overridePower(t, host.st, "vm1"), "an expired destination keeps its override")
}

// A migration which is offline completes on a domain which is paused, and only on one.
func TestMigrateStatusOnTheDestinationOfAnOfflineMigration(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		domains *migrationClient
		phase   hypervisorhelpers.VirtualMachineMigrationPhase
		failure string
	}{
		"paused domain": {
			domains: &migrationClient{
				domains:   []domain.Domain{{Name: "vm1"}},
				info:      domain.Info{State: uint32(libvirt.DomainPaused)},
				completed: domain.JobStats{Type: domain.JobCompleted, Elapsed: 3 * time.Second},
			},
			phase: hypervisorhelpers.VirtualMachineMigrationPhaseCompleted,
		},
		"running domain": {
			domains: &migrationClient{domains: []domain.Domain{{Name: "vm1"}}, info: domain.Info{State: uint32(libvirt.DomainRunning)}},
			phase:   hypervisorhelpers.VirtualMachineMigrationPhaseFailed,
			failure: "the domain is not paused on this host",
		},
		"no domain": {
			domains: &migrationClient{},
			phase:   hypervisorhelpers.VirtualMachineMigrationPhaseFailed,
			failure: "the domain is not paused on this host",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			host := newIncomingFor(t, clockwork.NewFakeClock(), test.domains, true)

			spec := awaitPhase(t, host.st, hypervisorhelpers.VirtualMachineMigrationPhasePreparing)
			require.True(t, spec.Offline)

			require.NoError(t, host.stream(t).Close())

			spec = awaitPhase(t, host.st, test.phase)
			require.True(t, spec.Offline)

			if test.failure != "" {
				require.Contains(t, spec.Error, test.failure)
			}

			require.Equal(t, hypervisorhelpers.PowerStateIncoming.String(), overridePower(t, host.st, "vm1"), "nothing started there")
		})
	}
}
