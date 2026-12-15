// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package talos

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/dustin/go-humanize"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/api/resource/definitions/enums"
	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
	"github.com/siderolabs/talos/pkg/reporter"
)

// how often a progress line is written when the output is not a terminal.
const plainProgressInterval = 2 * time.Second

type migrationProgress struct {
	rep     *reporter.Reporter
	flags   hypervisorMigrateFlags
	offline bool
	started bool
	last    time.Time
}

func (p *migrationProgress) report(resp *machine.VirtualMachineMigrateResponse, now time.Time) {
	if resp.GetPhase() != enums.HypervisorhelpersVirtualMachineMigrationPhase_VIRTUAL_MACHINE_MIGRATION_PHASE_MIGRATING {
		return
	}

	if !p.started {
		p.started = true

		p.rep.Report(reporter.Update{Message: startedLine(p.flags, p.offline), Status: reporter.StatusSucceeded})
	}

	// a terminal replaces its progress line, a log gets one every few seconds
	if !p.rep.IsColorized() && !p.last.IsZero() && now.Sub(p.last) < plainProgressInterval {
		return
	}

	p.last = now

	for _, line := range []string{memoryLine(resp), diskLine(resp)} {
		if line != "" {
			p.rep.Report(reporter.Update{Message: line, Status: reporter.StatusRunning})
		}
	}
}

func startedLine(flags hypervisorMigrateFlags, offline bool) string {
	downtime, bandwidth := "default downtime limit", "unlimited"

	if offline {
		downtime = "offline, guest paused"
	} else if flags.maxDowntime != 0 {
		downtime = "downtime limit " + flags.maxDowntime.String()
	}

	if flags.bwlimit != 0 {
		bandwidth = fmt.Sprintf("%d MiB/s", flags.bwlimit)
	}

	return fmt.Sprintf("migration started: %s, bandwidth %s", downtime, bandwidth)
}

func size(bytes uint64) string {
	return humanize.IBytes(bytes)
}

func rate(bytesPerSecond uint64) string {
	return humanize.IBytes(bytesPerSecond) + "/s"
}

func memoryLine(resp *machine.VirtualMachineMigrateResponse) string {
	memory := resp.GetMemory()
	if memory.GetTotal() == 0 {
		return ""
	}

	line := fmt.Sprintf("memory: %s of %s, %s", size(memory.GetProcessed()), size(memory.GetTotal()), rate(memory.GetBytesPerSecond()))

	if resp.GetMemoryPass() != 0 {
		line += fmt.Sprintf(", pass %d", resp.GetMemoryPass())
	}

	switch {
	case memory.GetProcessed() < memory.GetTotal() && resp.GetMemoryDirtyBytesPerSecond() != 0:
		line += ", guest dirties " + rate(resp.GetMemoryDirtyBytesPerSecond())
	case memory.GetProcessed() >= memory.GetTotal() && memory.GetRemaining() != 0:
		line += ", remaining " + size(memory.GetRemaining())
	}

	return line
}

func diskLine(resp *machine.VirtualMachineMigrateResponse) string {
	disks := resp.GetDisks()
	if disks.GetTotal() == 0 {
		return ""
	}

	return fmt.Sprintf("disk copy: %s of %s (%d%%), %s",
		size(disks.GetProcessed()), size(disks.GetTotal()), disks.GetProcessed()*100/disks.GetTotal(), rate(disks.GetBytesPerSecond()))
}

func completedLine(elapsed time.Duration, processed uint64) string {
	line := "migration completed in " + elapsed.Round(100*time.Millisecond).String()

	if seconds := elapsed.Seconds(); seconds > 0 {
		line += ", average " + rate(uint64(float64(processed)/seconds))
	}

	return line
}

func switchoverLine(downtime time.Duration) string {
	return "switchover: guest paused " + downtime.Round(time.Millisecond).String()
}

func (m *vmMigration) migrateWithProgress(offline bool) error {
	stream, err := m.c.HypervisorService().Migrate(m.srcCtx, &machine.VirtualMachineMigrateRequest{
		Name:                   m.name,
		DestinationAddress:     m.destinationAddr.String(),
		DestinationPort:        m.port,
		DestinationCertificate: m.certificate,
		Token:                  m.token,
		AllowUnsafe:            m.flags.allowUnsafeDiskCache,
		BandwidthMibPerSecond:  uint64(m.flags.bwlimit),
		MaxDowntimeMs:          uint64(m.flags.maxDowntime / time.Millisecond),
		ProgressTimeout:        durationpb.New(m.flags.progressTimeout),
		CompletionTimeout:      durationpb.New(m.flags.completionTimeout),
		DestinationDomainXml:   m.destinationXML,
		CopyDiskPaths:          copyPaths(m.copies),
		Offline:                offline,
		Copies:                 diskCopies(m.copies),
	})
	if err != nil {
		return err
	}

	progress := &migrationProgress{rep: m.rep, flags: m.flags, offline: offline}

	for {
		resp, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}

		if err != nil {
			return err
		}

		m.last = resp
		progress.report(resp, time.Now())
	}
}

func copyPaths(copies []diskCopy) []string {
	paths := make([]string, 0, len(copies))

	for _, c := range copies {
		paths = append(paths, c.path)
	}

	return paths
}

func diskCopies(copies []diskCopy) []*machine.VirtualMachineDiskCopy {
	result := make([]*machine.VirtualMachineDiskCopy, 0, len(copies))

	for _, c := range copies {
		result = append(result, &machine.VirtualMachineDiskCopy{
			Source:      &machine.VirtualMachineVolume{Pool: c.pool, Name: c.volume},
			Destination: &machine.VirtualMachineVolume{Pool: c.destinationPool, Name: c.destinationVolume},
		})
	}

	return result
}

// reportCompletion reports how the destination says the migration ended. No guest was paused for a while by an offline one.
func (m *vmMigration) reportCompletion(offline bool) error {
	ctx, cancel := context.WithTimeout(m.dstCtx, claimTimeout)
	defer cancel()

	var outcome *hypervisor.VirtualMachineMigrationStatusSpec

	err := waitResource(ctx, m.c, m.name, func(status *hypervisor.VirtualMachineMigrationStatus) bool {
		if !status.TypedSpec().Phase.Terminal() {
			return false
		}

		outcome = status.TypedSpec()

		return true
	})

	switch {
	case err != nil:
		m.warnf("the destination did not report the end of the migration: %v", err)
	case outcome.Phase != hypervisorhelpers.VirtualMachineMigrationPhaseCompleted:
		return fmt.Errorf("the source completed the migration, and the destination reports it %s: %s", outcome.Phase, outcome.Error)
	case outcome.Downtime > 0 && !offline:
		m.reportf("%s", switchoverLine(outcome.Downtime))
	}

	if line := completionLine(outcome, m.last); line != "" {
		m.reportf("%s", line)
	}

	return nil
}

// completionLine sums up a migration. The destination measures its duration and the memory it received; only the
// source counts the disks, and a rate over disks and memory together would mean nothing.
func completionLine(outcome *hypervisor.VirtualMachineMigrationStatusSpec, last *machine.VirtualMachineMigrateResponse) string {
	if outcome == nil && last == nil {
		return ""
	}

	elapsed, memory := last.GetElapsed().AsDuration(), last.GetMemory().GetProcessed()
	if outcome != nil && outcome.Elapsed > 0 {
		elapsed, memory = outcome.Elapsed, outcome.Memory.Data.Processed
	}

	// a completed copy copied all of the disks, which the last progress, read up to a second before the end, may not show
	disks := max(last.GetDisks().GetProcessed(), last.GetDisks().GetTotal())
	if disks == 0 {
		return completedLine(elapsed, memory)
	}

	return fmt.Sprintf("migration completed in %s: disks %s, memory %s", elapsed.Round(100*time.Millisecond), size(disks), size(memory))
}
