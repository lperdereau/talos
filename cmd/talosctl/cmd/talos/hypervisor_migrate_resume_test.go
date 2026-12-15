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
