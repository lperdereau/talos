// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package talos //nolint:testpackage // to test unexported function

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
	"github.com/siderolabs/talos/pkg/reporter"
)

const moveUUID = "3f1d2c58-9a0b-4c4e-8f55-0c9d8b2a1e77"

func TestSourceRemoved(t *testing.T) {
	t.Parallel()

	running := domainPresence{present: true, running: true}
	held := nodeFacts{declared: true, power: "stopped", uuid: moveUUID, domainUUID: moveUUID, domain: running, claimed: true, incoming: true}

	require.True(t, sourceRemoved(held))

	for name, change := range map[string]func(*nodeFacts){
		"told the end of the move":  func(f *nodeFacts) { f.incoming = false },
		"a guest still arriving":    func(f *nodeFacts) { f.domain = domainPresence{present: true} },
		"no guest":                  func(f *nodeFacts) { f.domain = domainPresence{} },
		"a domain it does not own":  func(f *nodeFacts) { f.claimed = false },
		"declared running":          func(f *nodeFacts) { f.power = "running" },
		"no UUID":                   func(f *nodeFacts) { f.uuid = "" },
		"the domain of another one": func(f *nodeFacts) { f.domainUUID = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			facts := held
			change(&facts)

			require.False(t, sourceRemoved(facts))
		})
	}
}

func TestClassifyMove(t *testing.T) {
	t.Parallel()

	running := domainPresence{present: true, running: true}
	paused := domainPresence{present: true}

	stoppedLeftover := nodeFacts{declared: true, power: "stopped", uuid: moveUUID}

	for name, test := range map[string]struct {
		source, destination nodeFacts
		moved               moveState
		refused             string
	}{
		"never completed": {
			source:      nodeFacts{declared: true, power: "running", domain: running, domainUUID: moveUUID},
			destination: stoppedLeftover,
			moved:       moveInterrupted,
		},
		"the guest moved": {
			source:      nodeFacts{declared: true, power: "running", domainUUID: moveUUID},
			destination: nodeFacts{declared: true, power: "stopped", uuid: moveUUID, domain: running, claimed: true},
			moved:       moveArrived,
		},
		"the guest moved, with the override": {
			source:      nodeFacts{declared: true, power: "running", domainUUID: moveUUID, migrated: true},
			destination: nodeFacts{declared: true, power: "stopped", uuid: moveUUID, domain: running, claimed: true},
			moved:       moveArrived,
		},
		"the guest moved, and the destination restarted": {
			source:      nodeFacts{declared: true, power: "running", domainUUID: moveUUID, migrated: true},
			destination: stoppedLeftover,
			moved:       moveArrivedRestarted,
		},
		"the destination restarted, the source has no domain spec": {
			source:      nodeFacts{declared: true, power: "running", migrated: true},
			destination: stoppedLeftover,
			moved:       moveArrivedRestarted,
		},
		"another virtual machine of the same name runs on the destination": {
			source:      nodeFacts{declared: true, power: "running", domainUUID: moveUUID},
			destination: nodeFacts{declared: true, power: "running", uuid: "other", domain: running, claimed: true},
			refused:     "not the leftover of a move",
		},
		"a virtual machine without a UUID runs on the destination": {
			source:      nodeFacts{declared: true, power: "running", domainUUID: moveUUID},
			destination: nodeFacts{declared: true, power: "stopped", domain: running, claimed: true},
			refused:     "not the leftover of a move",
		},
		"a copy of the document runs on the destination": {
			source:      nodeFacts{declared: true, power: "running", domainUUID: moveUUID},
			destination: nodeFacts{declared: true, power: "running", uuid: moveUUID, domain: running, claimed: true},
			refused:     "not the leftover of a move",
		},
		"both nodes run a domain": {
			source:      nodeFacts{declared: true, domain: running, domainUUID: moveUUID},
			destination: nodeFacts{declared: true, power: "stopped", uuid: moveUUID, domain: running, claimed: true},
			refused:     "both nodes have a domain",
		},
		"both nodes have a domain, one paused": {
			source:      nodeFacts{declared: true, domain: paused, domainUUID: moveUUID, migrated: true},
			destination: nodeFacts{declared: true, power: "stopped", uuid: moveUUID, domain: running, claimed: true},
			refused:     "both nodes have a domain",
		},
		"another UUID": {
			source:      nodeFacts{declared: true, domain: running, domainUUID: moveUUID},
			destination: nodeFacts{declared: true, power: "stopped", uuid: "other"},
			refused:     "not the leftover of a move",
		},
		"no UUID": {
			source:      nodeFacts{declared: true, domain: running, domainUUID: moveUUID},
			destination: nodeFacts{declared: true, power: "stopped"},
			refused:     "not the leftover of a move",
		},
		"the UUID of the destination only, without the override": {
			source:      nodeFacts{declared: true, power: "running"},
			destination: stoppedLeftover,
			refused:     "not the leftover of a move",
		},
		"the destination is declared running": {
			source:      nodeFacts{declared: true, domain: running, domainUUID: moveUUID},
			destination: nodeFacts{declared: true, power: "running", uuid: moveUUID},
			refused:     "not the leftover of a move",
		},
		"the destination runs a domain it does not own": {
			source:      nodeFacts{declared: true, domainUUID: moveUUID},
			destination: nodeFacts{declared: true, power: "stopped", uuid: moveUUID, domain: running},
			refused:     "not the leftover of a move",
		},
		"the source has no domain and had not moved": {
			source:      nodeFacts{declared: true, domainUUID: moveUUID},
			destination: stoppedLeftover,
			refused:     "not the leftover of a move",
		},
		"the source domain is not running": {
			source:      nodeFacts{declared: true, domain: paused, domainUUID: moveUUID},
			destination: stoppedLeftover,
			refused:     "not the leftover of a move",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			moved, err := classifyMove(test.source, test.destination)

			if test.refused == "" {
				require.NoError(t, err)
				require.Equal(t, test.moved, moved)

				return
			}

			require.ErrorContains(t, err, test.refused)
			require.ErrorContains(t, err, "found on the source: declared")
			require.ErrorContains(t, err, "found on the destination: declared")
		})
	}
}

func TestNodeFactsDescribeWhatWasFound(t *testing.T) {
	t.Parallel()

	require.Equal(t, "declared stopped, domain running, claimed, uuid "+moveUUID,
		nodeFacts{declared: true, power: "stopped", uuid: moveUUID, domain: domainPresence{present: true, running: true}, claimed: true}.String())
	require.Equal(t, "declared running, domain absent, migrated override",
		nodeFacts{declared: true, power: "running", migrated: true}.String())
	require.Equal(t, "not declared, domain absent", nodeFacts{}.String())
}

type abortClient struct {
	machine.HypervisorServiceClient

	err   error
	calls int
}

func (c *abortClient) MigrateAbort(context.Context, *machine.VirtualMachineMigrateAbortRequest, ...grpc.CallOption) (*machine.VirtualMachineMigrateAbortResponse, error) {
	c.calls++

	return &machine.VirtualMachineMigrateAbortResponse{}, c.err
}

func TestAbortWithoutAMigrationSettlesWhatIsFound(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		err     error
		running bool
		failure string
	}{
		"running":         {running: true},
		"not running":     {err: status.Error(codes.FailedPrecondition, "virtual machine is not being migrated from this host")},
		"another failure": {err: status.Error(codes.Unavailable, "node is down"), failure: "node is down"},
		"not allowed":     {err: status.Error(codes.PermissionDenied, "denied"), failure: "denied"},
		"plain error":     {err: errors.New("broken"), failure: "broken"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			aborter := &abortClient{err: test.err}
			m := &vmMigration{
				hypervisor: aborter,
				name:       "vm1",
				source:     "node-1",
				ctx:        t.Context(),
				rep:        reporter.New(reporter.WithOutputMode(reporter.OutputModePlain)),
			}

			running, err := m.abortIfRunning()

			if test.failure != "" {
				require.ErrorContains(t, err, test.failure)

				return
			}

			require.NoError(t, err)
			require.Equal(t, test.running, running)
			require.Equal(t, 1, aborter.calls)
		})
	}
}

// The domain of an offline move arrives paused, which a domain still arriving live is for a moment too: only a destination which completed
// an offline migration says it is the first.
func TestAPausedDomainIsTheArrivalOfAnOfflineMoveOnlyOnceTheDestinationSaysSo(t *testing.T) {
	t.Parallel()

	paused := domainPresence{present: true}
	source := nodeFacts{declared: true, power: "running", uuid: moveUUID, domainUUID: moveUUID}
	destination := nodeFacts{
		declared: true, power: "stopped", uuid: moveUUID, domainUUID: moveUUID, domain: paused,
		claimed: true, incoming: true, offlineArrived: true,
	}

	moved, err := classifyMove(source, destination)
	require.NoError(t, err)
	require.Equal(t, moveArrivedPaused, moved)
	require.True(t, sourceRemoved(destination))

	destination.offlineArrived = false

	_, err = classifyMove(source, destination)
	require.ErrorContains(t, err, "not the leftover of a move", "a live arrival is not taken for it")
	require.False(t, sourceRemoved(destination))

	destination.offlineArrived, destination.claimed = true, false

	_, err = classifyMove(source, destination)
	require.Error(t, err)

	destination.claimed = true
	source.domain = paused

	_, err = classifyMove(source, destination)
	require.ErrorContains(t, err, "both nodes have a domain")
}

// A command which aborts another one knows no mapping: the copy targets come from what the source recorded at the start.
func TestStartedCopies(t *testing.T) {
	t.Parallel()

	disks := []hypervisor.VirtualMachineDiskStatusSpec{disk("root", "local", "/var/mnt/local/vm1__root.raw", 1)}
	recorded := []hypervisor.VirtualMachineMigrationCopySpec{{
		SourcePool: "local", SourceVolume: "vm1__root.raw", DestinationPool: "local", DestinationVolume: "vm1__root.raw",
	}}

	migrating := hypervisor.VirtualMachineMigrationStatusSpec{
		Role:   hypervisorhelpers.VirtualMachineMigrationRoleSource,
		Phase:  hypervisorhelpers.VirtualMachineMigrationPhaseMigrating,
		Copies: recorded,
	}

	copies := startedCopies(migrating, true, disks)
	require.Len(t, copies, 1)
	require.Equal(t, "local", copies[0].destinationPool)
	require.Equal(t, "vm1__root.raw", copies[0].destinationVolume)
	require.Equal(t, "root", copies[0].name)

	aborted := migrating
	aborted.Phase = hypervisorhelpers.VirtualMachineMigrationPhaseAborted
	require.Len(t, startedCopies(aborted, true, disks), 1, "whatever the phase")

	destination := migrating
	destination.Role = hypervisorhelpers.VirtualMachineMigrationRoleDestination
	require.Nil(t, startedCopies(destination, true, disks))

	live := migrating
	live.Copies = nil
	require.Nil(t, startedCopies(live, true, disks), "a migration which copies nothing")
	require.Nil(t, startedCopies(migrating, false, disks), "no status")
}

func TestRecordedCopiesAreNamedByTheDisksOfTheNode(t *testing.T) {
	t.Parallel()

	disks := []hypervisor.VirtualMachineDiskStatusSpec{
		disk("root", "local", "/var/mnt/local/vm1__root.raw", 1),
		disk("data", "shared", "/var/mnt/shared/vm1__data.raw", 1),
	}

	copies := recordedCopies([]hypervisor.VirtualMachineMigrationCopySpec{
		{SourcePool: "local", SourceVolume: "vm1__root.raw", DestinationPool: "local", DestinationVolume: "vm1__root.raw"},
		{SourcePool: "gone", SourceVolume: "vm1__old.raw", DestinationPool: "fast", DestinationVolume: "vm1__old.raw"},
	}, disks)

	require.Equal(t, []diskCopy{
		{name: "root", pool: "local", destinationPool: "local", volume: "vm1__root.raw", destinationVolume: "vm1__root.raw", path: "/var/mnt/local/vm1__root.raw"},
		{name: "vm1__old.raw", pool: "gone", destinationPool: "fast", volume: "vm1__old.raw", destinationVolume: "vm1__old.raw"},
	}, copies, "a volume no disk has any more is still retired, by its volume")

	retired := retiredVolumes(copies, false)
	require.Equal(t, "vm1__root.raw", retired[0].GetName())
	require.Equal(t, "local", retired[0].GetPool())
}

// With a local pool of the same name on both nodes, a copied disk has the same path on both: only what the source recorded tells it from a shared disk.
func TestTheCopiesToRetireComeFromTheSourceWhenItHasThem(t *testing.T) {
	t.Parallel()

	m, _ := moveAfterTheMigration(t, false, hypervisorhelpers.PowerStateRunning)
	ctx := m.srcCtx

	for _, node := range []struct {
		ctx  context.Context //nolint:containedctx
		path string
	}{{m.srcCtx, "/var/mnt/local/vm1__root.raw"}, {m.dstCtx, "/var/mnt/local/vm1__root.raw"}} {
		status := hypervisor.NewVirtualMachineDiskStatus(hypervisor.NamespaceName, "vm1/root")
		*status.TypedSpec() = disk("root", "local", node.path, 1)
		status.TypedSpec().VirtualMachine = "vm1"
		require.NoError(t, m.c.State().Create(node.ctx, status))
	}

	computed, err := m.sourceCopies()
	require.NoError(t, err)
	require.Empty(t, computed, "the same path on both nodes looks shared")

	migration := hypervisor.NewVirtualMachineMigrationStatus(hypervisor.NamespaceName, "vm1")
	migration.TypedSpec().Role = hypervisorhelpers.VirtualMachineMigrationRoleSource
	migration.TypedSpec().Phase = hypervisorhelpers.VirtualMachineMigrationPhaseCompleted
	migration.TypedSpec().Copies = []hypervisor.VirtualMachineMigrationCopySpec{
		{SourcePool: "local", SourceVolume: "vm1__root.raw", DestinationPool: "local", DestinationVolume: "vm1__root.raw"},
	}
	require.NoError(t, m.c.State().Create(ctx, migration))

	recorded, err := m.sourceCopies()
	require.NoError(t, err)
	require.Len(t, recorded, 1)
	require.Equal(t, "root", recorded[0].name)
	require.Equal(t, "local", recorded[0].pool)
	require.Equal(t, "vm1__root.raw", recorded[0].volume)

	// a migration which did not complete, or which copied nothing, says nothing
	migration.TypedSpec().Phase = hypervisorhelpers.VirtualMachineMigrationPhaseFailed
	require.NoError(t, m.c.State().Update(ctx, migration))

	computed, err = m.sourceCopies()
	require.NoError(t, err)
	require.Empty(t, computed)
}
