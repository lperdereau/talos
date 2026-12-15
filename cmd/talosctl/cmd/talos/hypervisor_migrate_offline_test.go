// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package talos //nolint:testpackage // to test unexported function

import (
	"context"
	"io"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cosi-project/runtime/pkg/resource"
	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/cosi-project/runtime/pkg/state"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/api/resource/definitions/enums"
	"github.com/siderolabs/talos/pkg/machinery/client"
	"github.com/siderolabs/talos/pkg/machinery/config/container"
	hypervisorcfg "github.com/siderolabs/talos/pkg/machinery/config/types/hypervisor"
	"github.com/siderolabs/talos/pkg/machinery/config/types/meta"
	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
	configres "github.com/siderolabs/talos/pkg/machinery/resources/config"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
	"github.com/siderolabs/talos/pkg/reporter"
)

// nodeStates is the resource state of each node: the one a request reaches is the one its context names.
type nodeStates struct {
	state.State

	nodes map[string]state.State
}

func (n *nodeStates) of(ctx context.Context) state.State {
	md, _ := metadata.FromOutgoingContext(ctx)

	return n.nodes[md.Get("node")[0]]
}

func (n *nodeStates) Get(ctx context.Context, pointer resource.Pointer, options ...state.GetOption) (resource.Resource, error) {
	return n.of(ctx).Get(ctx, pointer, options...)
}

func (n *nodeStates) List(ctx context.Context, kind resource.Kind, options ...state.ListOption) (resource.List, error) {
	return n.of(ctx).List(ctx, kind, options...)
}

func (n *nodeStates) Create(ctx context.Context, res resource.Resource, options ...state.CreateOption) error {
	return n.of(ctx).Create(ctx, res, options...)
}

func (n *nodeStates) Update(ctx context.Context, res resource.Resource, options ...state.UpdateOption) error {
	return n.of(ctx).Update(ctx, res, options...)
}

func (n *nodeStates) Destroy(ctx context.Context, pointer resource.Pointer, options ...state.DestroyOption) error {
	return n.of(ctx).Destroy(ctx, pointer, options...)
}

func (n *nodeStates) UpdateWithConflicts(ctx context.Context, pointer resource.Pointer, updater state.UpdaterFunc, options ...state.UpdateOption) (resource.Resource, error) {
	return n.of(ctx).UpdateWithConflicts(ctx, pointer, updater, options...)
}

// fakeNodes plays two nodes: the services which answer the command, and the controllers which follow the power override and the document.
//
// A controller which finds a domain of the same definition leaves it alone, paused or not: that is what a start does, so a guest is only
// running once the domain is gone.
type fakeNodes struct {
	machine.HypervisorServiceClient

	t      *testing.T
	states *nodeStates

	mu     sync.Mutex
	events []string

	// migrate is the migration request
	migrate *machine.VirtualMachineMigrateRequest
}

func (f *fakeNodes) node(ctx context.Context) string {
	md, _ := metadata.FromOutgoingContext(ctx)

	return md.Get("node")[0]
}

func (f *fakeNodes) log(ctx context.Context, event string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.events = append(f.events, f.node(ctx)+": "+event)
}

func (f *fakeNodes) recorded() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return slices.Clone(f.events)
}

// react does what the controllers of a node do with what it declares.
func (f *fakeNodes) react(ctx context.Context) {
	st := f.states.of(ctx)

	spec, err := safe.StateGetByID[*hypervisor.VirtualMachineSpec](ctx, st, "vm1")
	if state.IsNotFoundError(err) {
		_ = st.Destroy(ctx, hypervisor.NewVirtualMachineDomainSpec(hypervisor.NamespaceName, "vm1").Metadata()) //nolint:errcheck

		return
	}

	require.NoError(f.t, err)

	override, err := safe.StateGetByID[*hypervisor.VirtualMachinePowerOverride](ctx, st, "vm1")
	if !state.IsNotFoundError(err) {
		require.NoError(f.t, err)
	}

	power := spec.TypedSpec().PowerState
	if override != nil {
		power = override.TypedSpec().PowerState
	}

	_, err = safe.StateUpdateWithConflicts(ctx, st, hypervisor.NewVirtualMachineDomainSpec(hypervisor.NamespaceName, "vm1").Metadata(),
		func(res *hypervisor.VirtualMachineDomainSpec) error {
			res.TypedSpec().PowerState = power
			res.TypedSpec().ObservedGeneration = hypervisor.VirtualMachineEffectiveGeneration(spec, override)

			return nil
		})
	if state.IsNotFoundError(err) {
		domainSpec := hypervisor.NewVirtualMachineDomainSpec(hypervisor.NamespaceName, "vm1")
		domainSpec.TypedSpec().PowerState = power
		domainSpec.TypedSpec().ObservedGeneration = hypervisor.VirtualMachineEffectiveGeneration(spec, override)
		err = st.Create(ctx, domainSpec)
	}

	require.NoError(f.t, err)

	_, err = st.Get(ctx, hypervisor.NewVirtualMachineDomainStatus(hypervisor.NamespaceName, "vm1").Metadata())
	domainThere := err == nil

	switch power {
	case hypervisorhelpers.PowerStateStopped.String():
		if domainThere {
			require.NoError(f.t, st.Destroy(ctx, hypervisor.NewVirtualMachineDomainStatus(hypervisor.NamespaceName, "vm1").Metadata()))
		}

		f.vmStatus(ctx, hypervisorhelpers.VirtualMachinePowerStateStopped)
	case hypervisorhelpers.PowerStateRunning.String():
		if !domainThere {
			running := hypervisor.NewVirtualMachineDomainStatus(hypervisor.NamespaceName, "vm1")
			running.TypedSpec().PowerState = hypervisorhelpers.VirtualMachinePowerStateRunning
			require.NoError(f.t, st.Create(ctx, running))
			f.log(ctx, "guest started")
		}

		f.vmStatus(ctx, hypervisorhelpers.VirtualMachinePowerStateRunning)
	}
}

func (f *fakeNodes) vmStatus(ctx context.Context, power hypervisorhelpers.VirtualMachinePowerState) {
	st := f.states.of(ctx)

	_, err := safe.StateUpdateWithConflicts(ctx, st, hypervisor.NewVirtualMachineStatus(hypervisor.NamespaceName, "vm1").Metadata(),
		func(res *hypervisor.VirtualMachineStatus) error {
			res.TypedSpec().PowerState = power
			res.TypedSpec().Stage = hypervisorhelpers.VirtualMachineStageReady

			return nil
		})
	if state.IsNotFoundError(err) {
		status := hypervisor.NewVirtualMachineStatus(hypervisor.NamespaceName, "vm1")
		status.TypedSpec().PowerState, status.TypedSpec().Stage = power, hypervisorhelpers.VirtualMachineStageReady
		err = st.Create(ctx, status)
	}

	require.NoError(f.t, err)
}

func (f *fakeNodes) Stop(ctx context.Context, request *machine.VirtualMachineStopRequest, _ ...grpc.CallOption) (*machine.VirtualMachineStopResponse, error) {
	if request.GetForce() {
		f.log(ctx, "stop, forced")
	} else {
		f.log(ctx, "stop")
	}

	override := hypervisor.NewVirtualMachinePowerOverride(hypervisor.NamespaceName, "vm1")
	override.TypedSpec().PowerState = hypervisorhelpers.PowerStateStopped.String()
	override.TypedSpec().StopRequest = "graceful/1"

	if err := f.states.of(ctx).Destroy(ctx, override.Metadata()); err != nil {
		require.True(f.t, state.IsNotFoundError(err))
	}

	require.NoError(f.t, f.states.of(ctx).Create(ctx, override))

	if f.node(ctx) == "source" {
		// a guest which obeys powers off
		_ = f.states.of(ctx).Destroy(ctx, hypervisor.NewVirtualMachineDomainStatus(hypervisor.NamespaceName, "vm1").Metadata()) //nolint:errcheck
	}

	f.react(ctx)

	return &machine.VirtualMachineStopResponse{}, nil
}

func (f *fakeNodes) MigrateEnd(ctx context.Context, request *machine.VirtualMachineMigrateEndRequest, _ ...grpc.CallOption) (*machine.VirtualMachineMigrateEndResponse, error) {
	f.log(ctx, "migration ended")

	st := f.states.of(ctx)

	override, err := safe.StateGetByID[*hypervisor.VirtualMachinePowerOverride](ctx, st, "vm1")
	if err == nil && (override.TypedSpec().PowerState == hypervisorhelpers.PowerStateIncoming.String() ||
		override.TypedSpec().PowerState == hypervisorhelpers.PowerStateMigrated.String()) {
		require.NoError(f.t, st.Destroy(ctx, override.Metadata()))
	}

	f.react(ctx)

	response := &machine.VirtualMachineMigrateEndResponse{}

	for _, volume := range request.GetRetiredVolumes() {
		response.Retired = append(response.Retired, &machine.VirtualMachineRetiredVolume{Pool: volume.GetPool(), Name: volume.GetName(), RetiredName: volume.GetName() + ".retired"})
	}

	return response, nil
}

type migrateStream struct {
	grpc.ClientStream

	responses []*machine.VirtualMachineMigrateResponse
}

func (s *migrateStream) Recv() (*machine.VirtualMachineMigrateResponse, error) {
	if len(s.responses) == 0 {
		return nil, io.EOF
	}

	response := s.responses[0]
	s.responses = s.responses[1:]

	return response, nil
}

func (f *fakeNodes) Migrate(ctx context.Context, request *machine.VirtualMachineMigrateRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[machine.VirtualMachineMigrateResponse], error) {
	f.log(ctx, "migrate")

	f.migrate = request

	// the domain which libvirt moves goes from the source to the destination, paused when offline
	if err := f.states.of(ctx).Destroy(ctx, hypervisor.NewVirtualMachineDomainStatus(hypervisor.NamespaceName, "vm1").Metadata()); err != nil {
		require.True(f.t, state.IsNotFoundError(err))
	}

	arrived := hypervisor.NewVirtualMachineDomainStatus(hypervisor.NamespaceName, "vm1")
	arrived.TypedSpec().PowerState = hypervisorhelpers.VirtualMachinePowerStateRunning

	if request.GetOffline() {
		arrived.TypedSpec().PowerState = hypervisorhelpers.VirtualMachinePowerStateStopped
	}

	destination := f.states.nodes["destination"]
	require.NoError(f.t, destination.Create(ctx, arrived))

	completed := hypervisor.NewVirtualMachineMigrationStatus(hypervisor.NamespaceName, "vm1")
	completed.TypedSpec().Phase = hypervisorhelpers.VirtualMachineMigrationPhaseCompleted
	completed.TypedSpec().Offline = request.GetOffline()
	completed.TypedSpec().Downtime = 70 * time.Millisecond
	require.NoError(f.t, destination.Create(ctx, completed))

	return &migrateStream{responses: []*machine.VirtualMachineMigrateResponse{
		{Phase: enums.HypervisorhelpersVirtualMachineMigrationPhase_VIRTUAL_MACHINE_MIGRATION_PHASE_MIGRATING},
	}}, nil
}

type fakeMachine struct {
	machine.MachineServiceClient

	nodes *fakeNodes
}

func (m *fakeMachine) ApplyConfiguration(ctx context.Context, request *machine.ApplyConfigurationRequest, _ ...grpc.CallOption) (*machine.ApplyConfigurationResponse, error) {
	st := m.nodes.states.of(ctx)

	power := ""

	if document, err := virtualMachineDocument(request.GetData(), "vm1"); err == nil {
		power, _, err = documentFields(document)
		require.NoError(m.nodes.t, err)
	}

	m.nodes.log(ctx, "configuration applied, power state "+power)

	if power == "" {
		require.NoError(m.nodes.t, st.Destroy(ctx, hypervisor.NewVirtualMachineSpec(hypervisor.NamespaceName, "vm1").Metadata()))
	} else {
		_, err := safe.StateUpdateWithConflicts(ctx, st, hypervisor.NewVirtualMachineSpec(hypervisor.NamespaceName, "vm1").Metadata(),
			func(res *hypervisor.VirtualMachineSpec) error {
				res.TypedSpec().PowerState = power

				return nil
			})
		require.NoError(m.nodes.t, err)
	}

	m.nodes.react(ctx)

	return &machine.ApplyConfigurationResponse{}, nil
}

// fakeClient is a client of the services above. Its fields are set by name: the client has no other way to be given a state, and the
// fields which hold the services are deprecated for the methods which return them.
func fakeClient(states state.State, machineService machine.MachineServiceClient, hypervisorService machine.HypervisorServiceClient) *client.Client {
	c := &client.Client{}
	fields := reflect.ValueOf(c).Elem()

	fields.FieldByName("COSI").Set(reflect.ValueOf(states))
	fields.FieldByName("MachineClient").Set(reflect.ValueOf(machineService))
	fields.FieldByName("HypervisorClient").Set(reflect.ValueOf(hypervisorService))

	return c
}

func machineConfigResource(t *testing.T, power hypervisorhelpers.PowerState) *configres.MachineConfig {
	t.Helper()

	cfg, err := container.New(&hypervisorcfg.VirtualMachineConfigV1Alpha1{
		MetaAPIVersion:   "v1alpha1",
		MetaKind:         hypervisorcfg.VirtualMachineConfigKind,
		MetaName:         "vm1",
		PowerStateConfig: power,
		CPUConfig:        hypervisorcfg.VirtualMachineCPU{CPUCount: 1},
		MemoryConfig:     hypervisorcfg.VirtualMachineMemory{MemorySize: meta.MustByteSize("1GiB")},
		FirmwareConfig:   hypervisorcfg.VirtualMachineFirmware{FirmwareType: hypervisorhelpers.VirtualMachineFirmwareTypeUEFI},
	})
	require.NoError(t, err)

	return configres.NewMachineConfig(cfg)
}

// moveAfterTheMigration is a move whose guest arrived on the destination, as the nodes are right after a migration completed: the source declares
// the virtual machine as it was, the destination declares it stopped and holds the incoming override and a claimed domain.
func moveAfterTheMigration(t *testing.T, offline bool, declared hypervisorhelpers.PowerState) (*vmMigration, *fakeNodes) {
	t.Helper()

	states := &nodeStates{nodes: map[string]state.State{"source": newTestState(), "destination": newTestState()}}
	nodes := &fakeNodes{t: t, states: states}
	ctx := t.Context()

	require.NoError(t, states.nodes["source"].Create(ctx, machineConfigResource(t, declared)))

	source := hypervisor.NewVirtualMachineSpec(hypervisor.NamespaceName, "vm1")
	source.TypedSpec().PowerState = declared.String()
	require.NoError(t, states.nodes["source"].Create(ctx, source))

	destination := hypervisor.NewVirtualMachineSpec(hypervisor.NamespaceName, "vm1")
	destination.TypedSpec().PowerState = hypervisorhelpers.PowerStateStopped.String()
	require.NoError(t, states.nodes["destination"].Create(ctx, destination))
	require.NoError(t, states.nodes["destination"].Create(ctx, machineConfigResource(t, hypervisorhelpers.PowerStateStopped)))

	override := hypervisor.NewVirtualMachinePowerOverride(hypervisor.NamespaceName, "vm1")
	override.TypedSpec().PowerState = hypervisorhelpers.PowerStateIncoming.String()
	require.NoError(t, states.nodes["destination"].Create(ctx, override))

	require.NoError(t, states.nodes["destination"].Create(ctx, hypervisor.NewVirtualMachineDomainSpec(hypervisor.NamespaceName, "vm1")))

	arrived := hypervisor.NewVirtualMachineDomainStatus(hypervisor.NamespaceName, "vm1")
	if !offline {
		arrived.TypedSpec().PowerState = hypervisorhelpers.VirtualMachinePowerStateRunning
	}

	require.NoError(t, states.nodes["destination"].Create(ctx, arrived))

	timed, cancel := context.WithTimeout(ctx, 30*time.Second)
	t.Cleanup(cancel)

	c := fakeClient(states, &fakeMachine{nodes: nodes}, nodes)

	return &vmMigration{
		c:           c,
		name:        "vm1",
		hypervisor:  nodes,
		source:      "source",
		destination: "destination",
		interrupted: ctx,
		ctx:         timed,
		srcCtx:      client.WithNode(timed, "source"),
		dstCtx:      client.WithNode(timed, "destination"),
		rep:         reporter.New(reporter.WithOutputMode(reporter.OutputModePlain)),
	}, nodes
}

// The guest of an offline move arrives paused: the destination has no domain before the guest is started, or it would stay paused.
func TestCompletingAnOfflineMoveStartsTheGuestOnceTheDomainIsGone(t *testing.T) {
	t.Parallel()

	m, nodes := moveAfterTheMigration(t, true, hypervisorhelpers.PowerStateRunning)

	// the destination claimed the domain, which the source no longer has
	require.NoError(t, m.complete(migrationPlan{power: "running", offline: true, guestMoved: true}))

	require.Equal(t, []string{
		"source: configuration applied, power state ",
		"source: migration ended",
		"destination: migration ended",
		"destination: configuration applied, power state running",
		"destination: guest started",
	}, nodes.recorded(), "the migration ends on the destination, which drops its paused domain, before the document says running")

	status, err := safe.StateGetByID[*hypervisor.VirtualMachineStatus](m.dstCtx, m.c.State(), "vm1")
	require.NoError(t, err)
	require.Equal(t, hypervisorhelpers.VirtualMachinePowerStateRunning, status.TypedSpec().PowerState)
}

func TestCompletingAnOfflineMoveOfAVirtualMachineDeclaredStopped(t *testing.T) {
	t.Parallel()

	m, nodes := moveAfterTheMigration(t, true, hypervisorhelpers.PowerStateStopped)

	require.NoError(t, m.complete(migrationPlan{power: "stopped", offline: true, guestMoved: true}))
	require.NotContains(t, nodes.recorded(), "destination: guest started")
	require.Contains(t, nodes.recorded(), "destination: migration ended")

	_, err := m.c.State().Get(m.dstCtx, hypervisor.NewVirtualMachineDomainStatus(hypervisor.NamespaceName, "vm1").Metadata())
	require.True(t, state.IsNotFoundError(err), "no domain is left on the destination")
}

// A virtual machine stopped by an operator, and declared running, stays stopped: the paused domain goes by a forced stop, which does not ask the guest.
func TestCompletingAnOfflineMoveOfAVirtualMachineStoppedByAnOperator(t *testing.T) {
	t.Parallel()

	m, nodes := moveAfterTheMigration(t, true, hypervisorhelpers.PowerStateRunning)

	require.NoError(t, m.complete(migrationPlan{power: "running", stopped: true, offline: true, guestMoved: true}))

	events := nodes.recorded()
	require.Contains(t, events, "destination: stop, forced")
	require.Less(t, slices.Index(events, "destination: stop, forced"), slices.Index(events, "destination: configuration applied, power state running"))
	require.NotContains(t, events, "destination: guest started")
}

// A live move still waits for the claim and keeps the guest running through the end of the migration.
func TestCompletingALiveMoveIsUnchanged(t *testing.T) {
	t.Parallel()

	m, nodes := moveAfterTheMigration(t, false, hypervisorhelpers.PowerStateRunning)

	require.NoError(t, m.complete(migrationPlan{power: "running", guestMoved: true}))

	require.Equal(t, []string{
		"source: configuration applied, power state ",
		"source: migration ended",
		"destination: configuration applied, power state running",
		"destination: migration ended",
	}, nodes.recorded(), "the document says running before the override goes, so the guest which runs is left alone")
}

func TestMovingOfflineAsksTheSourceForAnOfflineMigration(t *testing.T) {
	t.Parallel()

	for name, restart := range map[string]bool{"stopped": false, "restart": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			m, nodes := moveAfterTheMigration(t, false, hypervisorhelpers.PowerStateRunning)

			// the guest runs on the source until it is asked to power off
			running := hypervisor.NewVirtualMachineDomainStatus(hypervisor.NamespaceName, "vm1")
			running.TypedSpec().PowerState = hypervisorhelpers.VirtualMachinePowerStateRunning
			require.NoError(t, m.c.State().Create(m.srcCtx, running))
			require.NoError(t, m.c.State().Destroy(m.dstCtx, hypervisor.NewVirtualMachineDomainStatus(hypervisor.NamespaceName, "vm1").Metadata()))

			m.flags.restart = restart
			m.copies = []diskCopy{{name: "root", pool: "local", destinationPool: "fast", volume: "vm1__root.raw", destinationVolume: "vm1__root.raw", path: "/var/mnt/local/vm1__root.raw"}}

			if !restart {
				require.NoError(t, m.c.State().Destroy(m.srcCtx, hypervisor.NewVirtualMachineDomainStatus(hypervisor.NamespaceName, "vm1").Metadata()))
			}

			release, err := m.moveOffline(!restart)
			require.NoError(t, err)
			release()

			request := nodes.migrate
			require.True(t, request.GetOffline())
			require.Equal(t, []string{"/var/mnt/local/vm1__root.raw"}, request.GetCopyDiskPaths())
			require.Len(t, request.GetCopies(), 1)
			require.Equal(t, "local", request.GetCopies()[0].GetSource().GetPool())
			require.Equal(t, "fast", request.GetCopies()[0].GetDestination().GetPool())

			events := nodes.recorded()
			require.Equal(t, restart, slices.Contains(events, "source: stop"), "only a restart asks the guest to power off")
			require.Equal(t, "source: migrate", events[len(events)-1])
		})
	}
}

func TestALiveMoveAsksTheSourceForALiveMigration(t *testing.T) {
	t.Parallel()

	m, nodes := moveAfterTheMigration(t, false, hypervisorhelpers.PowerStateRunning)

	running := hypervisor.NewVirtualMachineDomainStatus(hypervisor.NamespaceName, "vm1")
	running.TypedSpec().PowerState = hypervisorhelpers.VirtualMachinePowerStateRunning
	require.NoError(t, m.c.State().Create(m.srcCtx, running))
	require.NoError(t, m.c.State().Destroy(m.dstCtx, hypervisor.NewVirtualMachineDomainStatus(hypervisor.NamespaceName, "vm1").Metadata()))

	release, err := m.moveLive()
	require.NoError(t, err)
	release()

	require.False(t, nodes.migrate.GetOffline())
}

func TestWaitingForTheEndOfAnOfflineMigration(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		phase                  hypervisorhelpers.VirtualMachineMigrationPhase
		onSource, onDestinaton bool
		arrived                bool
	}{
		"completed":                    {phase: hypervisorhelpers.VirtualMachineMigrationPhaseCompleted, arrived: true},
		"aborted":                      {phase: hypervisorhelpers.VirtualMachineMigrationPhaseAborted},
		"failed, and the domain moved": {phase: hypervisorhelpers.VirtualMachineMigrationPhaseFailed, onDestinaton: true, arrived: true},
		"failed, and the domain stayed": {
			phase: hypervisorhelpers.VirtualMachineMigrationPhaseFailed, onSource: true,
		},
		"failed, and the domain is nowhere": {phase: hypervisorhelpers.VirtualMachineMigrationPhaseFailed},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			m, _ := moveAfterTheMigration(t, true, hypervisorhelpers.PowerStateRunning)
			domainStatus := hypervisor.NewVirtualMachineDomainStatus(hypervisor.NamespaceName, "vm1")

			require.NoError(t, m.c.State().Destroy(m.dstCtx, domainStatus.Metadata()))

			if test.onSource {
				require.NoError(t, m.c.State().Create(m.srcCtx, domainStatus))
			}

			if test.onDestinaton {
				require.NoError(t, m.c.State().Create(m.dstCtx, hypervisor.NewVirtualMachineDomainStatus(hypervisor.NamespaceName, "vm1")))
			}

			migration := hypervisor.NewVirtualMachineMigrationStatus(hypervisor.NamespaceName, "vm1")
			migration.TypedSpec().Phase, migration.TypedSpec().Offline = test.phase, true
			require.NoError(t, m.c.State().Create(m.srcCtx, migration))

			arrived, err := m.waitOfflineOutcome()
			require.NoError(t, err)
			require.Equal(t, test.arrived, arrived)
		})
	}
}

func TestTheSourceSaysWhetherItsMigrationIsOffline(t *testing.T) {
	t.Parallel()

	m, _ := moveAfterTheMigration(t, true, hypervisorhelpers.PowerStateRunning)

	offline, err := m.sourceMigratesOffline()
	require.NoError(t, err)
	require.False(t, offline, "no migration, no status")

	migration := hypervisor.NewVirtualMachineMigrationStatus(hypervisor.NamespaceName, "vm1")
	migration.TypedSpec().Offline = true
	require.NoError(t, m.c.State().Create(m.srcCtx, migration))

	offline, err = m.sourceMigratesOffline()
	require.NoError(t, err)
	require.True(t, offline)
}
