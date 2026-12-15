// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisor_test

import (
	"net/netip"
	"testing"
	"time"

	"github.com/cosi-project/runtime/pkg/resource/protobuf"
	"github.com/cosi-project/runtime/pkg/state"
	"github.com/cosi-project/runtime/pkg/state/impl/inmem"
	"github.com/cosi-project/runtime/pkg/state/registry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
)

func TestVirtualMachineMigrationStatusRegister(t *testing.T) {
	t.Parallel()

	resources := state.WrapCore(inmem.NewState())

	require.NoError(t, registry.NewResourceRegistry(resources).Register(t.Context(), &hypervisor.VirtualMachineMigrationStatus{}))
}

func TestVirtualMachineMigrationStatusRoundTrip(t *testing.T) {
	t.Parallel()

	res := hypervisor.NewVirtualMachineMigrationStatus(hypervisor.NamespaceName, "vm1")
	*res.TypedSpec() = hypervisor.VirtualMachineMigrationStatusSpec{
		Role:                  hypervisorhelpers.VirtualMachineMigrationRoleSource,
		Phase:                 hypervisorhelpers.VirtualMachineMigrationPhaseMigrating,
		Peer:                  netip.MustParseAddr("192.0.2.2"),
		Started:               time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC),
		Finished:              time.Date(2026, 12, 15, 10, 0, 21, 0, time.UTC),
		MaxDowntime:           300 * time.Millisecond,
		BandwidthMiBPerSecond: 200,
		Memory: hypervisor.VirtualMachineMigrationMemorySpec{
			Data:                hypervisor.VirtualMachineMigrationDataSpec{Total: 1 << 30, Processed: 412 << 20, Remaining: 612 << 20, BytesPerSecond: 380 << 20},
			Pass:                2,
			DirtyBytesPerSecond: 12 << 20,
		},
		Disks:    hypervisor.VirtualMachineMigrationDataSpec{Total: 8 << 30, Processed: 2 << 30, Remaining: 6 << 30, BytesPerSecond: 410 << 20},
		Downtime: 74 * time.Millisecond,
		Elapsed:  21400 * time.Millisecond,
		Error:    "no progress for 2m30s",
		Copies: []hypervisor.VirtualMachineMigrationCopySpec{
			{SourcePool: "local", SourceVolume: "vm1__root.raw", DestinationPool: "fast", DestinationVolume: "vm1__root.raw"},
		},
		Offline: true,
	}

	encoded, err := protobuf.FromResource(res)
	require.NoError(t, err)

	wire, err := encoded.Marshal()
	require.NoError(t, err)

	decoded, err := protobuf.Unmarshal(wire)
	require.NoError(t, err)

	roundTrip, err := protobuf.UnmarshalResource(decoded)
	require.NoError(t, err)
	require.IsType(t, res, roundTrip)
	assert.Equal(t, res.TypedSpec(), roundTrip.(*hypervisor.VirtualMachineMigrationStatus).TypedSpec())
}
