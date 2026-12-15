// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package talos //nolint:testpackage // to test unexported function

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
)

const (
	kib = 1 << 10
	mib = 1 << 20
	gib = 1 << 30
)

func dataProgress(total, processed, remaining, perSecond uint64) *machine.VirtualMachineMigrateDataProgress {
	return &machine.VirtualMachineMigrateDataProgress{Total: total, Processed: processed, Remaining: remaining, BytesPerSecond: perSecond}
}

func TestMemoryLine(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		response *machine.VirtualMachineMigrateResponse
		line     string
	}{
		"nothing reported": {response: &machine.VirtualMachineMigrateResponse{}},
		"first pass": {
			response: &machine.VirtualMachineMigrateResponse{
				Memory: dataProgress(gib, 412*mib, 612*mib, 380*mib), MemoryPass: 1, MemoryDirtyBytesPerSecond: 12 * mib,
			},
			line: "memory: 412 MiB of 1.0 GiB, 380 MiB/s, pass 1, guest dirties 12 MiB/s",
		},
		"memory sent, pages left": {
			response: &machine.VirtualMachineMigrateResponse{
				Memory: dataProgress(gib, gib, 6*mib, 395*mib), MemoryPass: 3, MemoryDirtyBytesPerSecond: 12 * mib,
			},
			line: "memory: 1.0 GiB of 1.0 GiB, 395 MiB/s, pass 3, remaining 6.0 MiB",
		},
		"sent twice over, nothing left": {
			response: &machine.VirtualMachineMigrateResponse{Memory: dataProgress(gib, 2*gib, 0, 100*kib), MemoryPass: 4},
			line:     "memory: 2.0 GiB of 1.0 GiB, 100 KiB/s, pass 4",
		},
		"no pass yet": {
			response: &machine.VirtualMachineMigrateResponse{Memory: dataProgress(gib, 10*mib, gib-10*mib, 5*mib)},
			line:     "memory: 10 MiB of 1.0 GiB, 5.0 MiB/s",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			require.Equal(t, test.line, memoryLine(test.response))
		})
	}
}

func TestDiskLine(t *testing.T) {
	t.Parallel()

	require.Empty(t, diskLine(&machine.VirtualMachineMigrateResponse{}), "no disk line unless libvirt reports disk data")

	require.Equal(t, "disk copy: 2.1 GiB of 8.0 GiB (26%), 410 MiB/s",
		diskLine(&machine.VirtualMachineMigrateResponse{Disks: dataProgress(8*gib, 2*gib+gib/10, 6*gib, 410*mib)}))

	require.Equal(t, "disk copy: 8.0 GiB of 8.0 GiB (100%), 0 B/s",
		diskLine(&machine.VirtualMachineMigrateResponse{Disks: dataProgress(8*gib, 8*gib, 0, 0)}))
}

func TestStartedLine(t *testing.T) {
	t.Parallel()

	require.Equal(t, "migration started: default downtime limit, bandwidth unlimited", startedLine(hypervisorMigrateFlags{}, false))
	require.Equal(t, "migration started: downtime limit 300ms, bandwidth 200 MiB/s",
		startedLine(hypervisorMigrateFlags{maxDowntime: 300 * time.Millisecond, bwlimit: 200}, false))

	// no pause is bounded when the guest never runs, whatever the downtime says
	require.Equal(t, "migration started: offline, guest paused, bandwidth unlimited", startedLine(hypervisorMigrateFlags{}, true))
	require.Equal(t, "migration started: offline, guest paused, bandwidth 50 MiB/s",
		startedLine(hypervisorMigrateFlags{maxDowntime: 300 * time.Millisecond, bwlimit: 50}, true))
}

func TestCompletedAndSwitchoverLines(t *testing.T) {
	t.Parallel()

	require.Equal(t, "migration completed in 21.4s, average 406 MiB/s", completedLine(21437*time.Millisecond, 8*gib+gib/2))
	require.Equal(t, "migration completed in 8.1s, average 36 MiB/s", completedLine(8073*time.Millisecond, 307116774))
	require.Equal(t, "migration completed in 0s", completedLine(0, 0))
	require.Equal(t, "switchover: guest paused 74ms", switchoverLine(74*time.Millisecond+300*time.Microsecond))
}

func TestCompletionLine(t *testing.T) {
	t.Parallel()

	outcome := &hypervisor.VirtualMachineMigrationStatusSpec{
		Elapsed: 10 * time.Second,
		Memory:  hypervisor.VirtualMachineMigrationMemorySpec{Data: hypervisor.VirtualMachineMigrationDataSpec{Processed: gib}},
	}

	memoryOnly := &machine.VirtualMachineMigrateResponse{
		Memory:  dataProgress(gib, gib/2, 0, 0),
		Elapsed: durationpb.New(9 * time.Second),
	}

	withDisks := &machine.VirtualMachineMigrateResponse{
		Memory:  dataProgress(gib, gib/2, 0, 0),
		Disks:   dataProgress(7*gib, 7*gib, 0, 0),
		Elapsed: durationpb.New(9 * time.Second),
	}

	require.Equal(t, completedLine(10*time.Second, gib), completionLine(outcome, memoryOnly), "what the destination measured")
	require.Equal(t, completedLine(9*time.Second, gib/2), completionLine(nil, memoryOnly), "the last progress of the source, when the destination reports none")
	require.Equal(t, "migration completed in 10s: disks 7.0 GiB, memory 1.0 GiB", completionLine(outcome, withDisks))
	require.Equal(t, "migration completed in 9s: disks 7.0 GiB, memory 512 MiB", completionLine(nil, withDisks))
	require.Equal(t, completedLine(10*time.Second, gib), completionLine(outcome, nil))
	require.Empty(t, completionLine(nil, nil))

	partway := &machine.VirtualMachineMigrateResponse{Disks: dataProgress(8*gib, 3*gib, 5*gib, 0), Elapsed: durationpb.New(6 * time.Second)}
	require.Equal(t, "migration completed in 10s: disks 8.0 GiB, memory 1.0 GiB", completionLine(outcome, partway),
		"the last progress was read before the copy ended")
}
