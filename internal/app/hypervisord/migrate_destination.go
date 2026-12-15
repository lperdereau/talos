// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisord

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/digitalocean/go-libvirt"
	"go.uber.org/zap"

	"github.com/siderolabs/talos/internal/pkg/libvirt/domain"
	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
)

// finishIncomingTimeout bounds finishIncoming.
const finishIncomingTimeout = 2 * time.Minute

// markStreamRelayed marks the migration as under way once a stream carries the memory or the disks.
func (s *Service) markStreamRelayed(ctx context.Context, name string, kind streamKind) {
	if kind != streamMemory && kind != streamDisks {
		return
	}

	s.incomingMu.Lock()

	if opened, ok := s.incoming[name]; ok {
		opened.arrived = true
	}

	s.incomingMu.Unlock()

	status := s.migrationStatus(name)
	if status == nil {
		return
	}

	if err := status.update(ctx, func(spec *hypervisor.VirtualMachineMigrationStatusSpec) {
		if spec.Phase == hypervisorhelpers.VirtualMachineMigrationPhasePreparing {
			spec.Phase = hypervisorhelpers.VirtualMachineMigrationPhaseMigrating
		}
	}); err != nil {
		s.logger.Warn("failed to publish the start of an incoming migration", zap.String("virtual_machine", name), zap.Error(err))
	}
}

func (s *Service) endIncomingStatus(name string, phase hypervisorhelpers.VirtualMachineMigrationPhase, reason string) {
	status := s.migrationStatus(name)
	if status == nil {
		return
	}

	now := s.clock.Now()

	if err := status.update(context.Background(), func(spec *hypervisor.VirtualMachineMigrationStatusSpec) {
		spec.Phase = phase
		spec.Finished = now
		spec.Error = reason

		if spec.Elapsed == 0 {
			spec.Elapsed = now.Sub(spec.Started)
		}
	}); err != nil {
		s.logger.Warn("failed to publish the end of an incoming migration", zap.String("virtual_machine", name), zap.Error(err))
	}
}

// finishIncoming ends the status of a migration which came in, once its streams ended: completed
// with the statistics of the migration when the domain runs on this host, or is paused here for an
// offline migration, failed otherwise.
func (s *Service) finishIncoming(name string) {
	ctx, cancel := context.WithTimeout(context.Background(), finishIncomingTimeout)
	defer cancel()

	status := s.migrationStatus(name)
	if status == nil {
		return
	}

	current, _ := status.snapshot()

	stats, err := s.readIncomingJobStats(ctx, name, current.Offline)
	if err != nil {
		s.endIncomingStatus(name, hypervisorhelpers.VirtualMachineMigrationPhaseFailed, err.Error())

		return
	}

	now := s.clock.Now()

	if err = status.update(ctx, func(spec *hypervisor.VirtualMachineMigrationStatusSpec) {
		spec.Phase = hypervisorhelpers.VirtualMachineMigrationPhaseCompleted
		spec.Finished = now
		spec.Elapsed = stats.Elapsed
		spec.Downtime = stats.Downtime
		spec.Memory = hypervisor.VirtualMachineMigrationMemorySpec{
			Data:                dataSpec(stats.Memory.DataStats),
			Pass:                stats.Memory.Iteration,
			DirtyBytesPerSecond: stats.Memory.DirtyBytesPerSecond,
		}
		spec.Disks = dataSpec(stats.Disk)

		if spec.Elapsed == 0 {
			spec.Elapsed = now.Sub(spec.Started)
		}
	}); err != nil {
		s.logger.Warn("failed to publish the end of an incoming migration", zap.String("virtual_machine", name), zap.Error(err))
	}
}

// readIncomingJobStats returns the statistics of the migration which completed on this host, and an
// error when the domain is not running here, or not paused here for an offline migration.
func (s *Service) readIncomingJobStats(ctx context.Context, name string, offline bool) (domain.JobStats, error) {
	if s.domains == nil {
		return domain.JobStats{}, errors.New("the migration streams ended, and this host has no domain connector to tell where the virtual machine is")
	}

	identity, err := domainIdentity(ctx, s.power, name)
	if err != nil {
		return domain.JobStats{}, fmt.Errorf("error reading the definition of the virtual machine after the migration streams ended: %w", err)
	}

	client, err := s.domains(ctx)
	if err != nil {
		return domain.JobStats{}, fmt.Errorf("error connecting to the QEMU daemon after the migration streams ended: %w", err)
	}

	defer client.Close()

	arrived, word := libvirt.DomainRunning, "running"
	if offline {
		arrived, word = libvirt.DomainPaused, "paused"
	}

	inState, err := domainInState(client, identity, arrived)
	if err != nil {
		return domain.JobStats{}, fmt.Errorf("error reading the domain after the migration streams ended: %w", err)
	}

	if !inState {
		return domain.JobStats{}, fmt.Errorf("the migration streams ended, and the domain is not %s on this host", word)
	}

	stats, err := client.CompletedJobStats(identity)
	if err != nil {
		s.logger.Warn("cannot read the statistics of a completed migration", zap.String("virtual_machine", name), zap.Error(err))
	}

	return stats, nil
}

func domainInState(client domain.Client, identity domain.Domain, want libvirt.DomainState) (bool, error) {
	domains, err := client.Domains()
	if err != nil {
		return false, err
	}

	if !slices.ContainsFunc(domains, func(d domain.Domain) bool { return d.Name == identity.Name }) {
		return false, nil
	}

	info, err := client.Info(identity)
	if err != nil {
		return false, err
	}

	return libvirt.DomainState(info.State) == want, nil
}
