// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisord

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"sync"
	"time"

	"github.com/cosi-project/runtime/pkg/safe"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/siderolabs/talos/internal/pkg/libvirt/domain"
	"github.com/siderolabs/talos/internal/pkg/libvirt/migrated"
	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
)

// sourceMigration is a migration running on this host, which the call that started it only follows.
type sourceMigration struct {
	name   string
	status *migrationStatus
	// offline says the guest never runs: its domain is created paused on this host
	offline bool
	// copies are the volumes copied to the destination
	copies []migrated.Copy

	// done closes once the status is final; err is read after that
	done chan struct{}
	err  error

	mu     sync.Mutex
	reason string
}

// Migrate implements machine.HypervisorServiceServer.
func (s *Service) Migrate(in *machine.VirtualMachineMigrateRequest, stream grpc.ServerStreamingServer[machine.VirtualMachineMigrateResponse]) error {
	destination, dir, err := s.checkMigrate(in)
	if err != nil {
		return err
	}

	migration, err := s.startMigration(stream.Context(), in, destination, dir)
	if err != nil {
		return err
	}

	return migration.follow(stream.Context(), stream.Send)
}

func (s *Service) startMigration(caller context.Context, in *machine.VirtualMachineMigrateRequest, destination netip.Addr, dir string) (*sourceMigration, error) {
	name := in.GetName()
	migration := &sourceMigration{name: name, offline: in.GetOffline(), copies: migratedCopies(in.GetCopies()), done: make(chan struct{})}

	s.migratingMu.Lock()

	if _, running := s.migrating[name]; running {
		s.migratingMu.Unlock()

		return nil, status.Errorf(codes.AlreadyExists, "virtual machine %q is being migrated already", name)
	}

	s.migrating[name] = migration

	s.migratingMu.Unlock()

	var err error

	migration.status, err = s.beginMigrationStatus(context.Background(), name, hypervisor.VirtualMachineMigrationStatusSpec{
		Role:                  hypervisorhelpers.VirtualMachineMigrationRoleSource,
		Phase:                 hypervisorhelpers.VirtualMachineMigrationPhasePreparing,
		Peer:                  destination.Unmap(),
		Started:               s.clock.Now(),
		MaxDowntime:           time.Duration(in.GetMaxDowntimeMs()) * time.Millisecond,
		BandwidthMiBPerSecond: in.GetBandwidthMibPerSecond(),
		Copies:                statusCopies(migration.copies),
		Offline:               migration.offline,
	})
	if err != nil {
		s.removeMigration(name)

		return nil, status.Error(codes.Internal, err.Error())
	}

	go func() {
		migration.end(s, s.migrate(caller, migration, in, destination, dir))
	}()

	return migration, nil
}

func (s *Service) runningMigration(name string) *sourceMigration {
	s.migratingMu.Lock()
	defer s.migratingMu.Unlock()

	return s.migrating[name]
}

func (s *Service) removeMigration(name string) {
	s.migratingMu.Lock()
	defer s.migratingMu.Unlock()

	delete(s.migrating, name)
}

func (m *sourceMigration) follow(ctx context.Context, send func(*machine.VirtualMachineMigrateResponse) error) error {
	for {
		spec, changed := m.status.snapshot()

		if err := send(migrateResponse(spec)); err != nil {
			return err
		}

		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-m.done:
			select {
			case <-changed:
				final, _ := m.status.snapshot()

				if err := send(migrateResponse(final)); err != nil {
					return err
				}
			default:
			}

			return m.err
		case <-changed:
		}
	}
}

func (m *sourceMigration) setReason(reason string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.reason != "" {
		return false
	}

	m.reason = reason

	return true
}

func (m *sourceMigration) clearReason() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.reason = ""
}

func (m *sourceMigration) abortReason() string {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.reason
}

func (m *sourceMigration) abort(ctx context.Context, s *Service, reason string) error {
	if !m.setReason(reason) {
		return nil
	}

	if err := s.abortMigration(ctx, m.name); err != nil {
		m.clearReason()

		return err
	}

	return nil
}

func (m *sourceMigration) end(s *Service, err error) {
	ctx := context.Background()
	now := s.clock.Now()

	phase := hypervisorhelpers.VirtualMachineMigrationPhaseCompleted
	reason := ""

	if err != nil {
		phase, reason = hypervisorhelpers.VirtualMachineMigrationPhaseFailed, status.Convert(err).Message()

		if abortReason := m.abortReason(); abortReason != "" && status.Code(err) == codes.Aborted {
			phase, reason = hypervisorhelpers.VirtualMachineMigrationPhaseAborted, abortReason
		}
	}

	if updateErr := m.status.update(ctx, func(spec *hypervisor.VirtualMachineMigrationStatusSpec) {
		spec.Phase = phase
		spec.Finished = now
		spec.Elapsed = now.Sub(spec.Started)
		spec.Error = reason

		if err == nil {
			spec.Memory.Data.Remaining = 0
			spec.Memory.Data.BytesPerSecond = 0
			spec.Disks.BytesPerSecond = 0
			// the source measures no pause: the destination reports it
			spec.Downtime = 0
		}
	}); updateErr != nil {
		s.logger.Warn("failed to publish the end of a virtual machine migration", zap.String("virtual_machine", m.name), zap.Error(updateErr))
	}

	s.removeMigration(m.name)

	m.err = err

	close(m.done)
}

// migrate runs the migration: a caller which goes away before libvirt is asked to migrate gets
// nothing started, and after that it does not matter.
func (s *Service) migrate(caller context.Context, m *sourceMigration, in *machine.VirtualMachineMigrateRequest, destination netip.Addr, dir string) error {
	name := in.GetName()

	unlock, err := s.lockVirtualMachine(caller, name)
	if err != nil {
		return err
	}

	defer unlock()

	// from here on the override is ours to restore, and libvirt's migration is not to be cut halfway,
	// so both run in a context the caller going away does not end
	work := context.Background()

	identity, err := s.migratable(work, name, m.offline)
	if err != nil {
		return err
	}

	previous, err := s.previousOverride(work, name)
	if err != nil {
		return err
	}

	if err = s.writeMigratedOverride(work, name, previous); err != nil {
		return err
	}

	return s.migrateDomain(caller, m, in, destination, dir, identity, previous)
}

// migratable refuses a virtual machine which is not ready to be migrated as asked, and returns its domain.
//
// A virtual machine to migrate offline is stopped, and has no domain on this host: the one which is migrated is created here.
func (s *Service) migratable(ctx context.Context, name string, offline bool) (domain.Domain, error) {
	if !offline {
		if err := s.assertRunningAndReady(ctx, name); err != nil {
			return domain.Domain{}, err
		}

		return domainIdentity(ctx, s.power, name)
	}

	if err := s.assertReady(ctx, name, hypervisorhelpers.PowerStateStopped); err != nil {
		return domain.Domain{}, err
	}

	identity, err := domainIdentity(ctx, s.power, name)
	if err != nil {
		return domain.Domain{}, err
	}

	here, err := s.domainHere(ctx, identity)
	if err != nil {
		return domain.Domain{}, status.Errorf(codes.Unavailable, "cannot tell whether virtual machine %q has a domain on this host: %v", name, err)
	}

	if here {
		return domain.Domain{}, status.Errorf(codes.FailedPrecondition, "virtual machine %q has a domain on this host: it is not stopped", name)
	}

	return identity, nil
}

// createPausedDomain creates the domain of a virtual machine which is stopped, from the definition rendered under the migrated override.
func (s *Service) createPausedDomain(ctx context.Context, client domain.Client, identity domain.Domain) error {
	definition, err := safe.StateGetByID[*hypervisor.VirtualMachineDomainSpec](ctx, s.power, identity.Name)
	if err != nil {
		return fmt.Errorf("error reading the definition of virtual machine %q: %w", identity.Name, err)
	}

	if definition.TypedSpec().DomainXML == "" {
		return fmt.Errorf("virtual machine %q has no rendered definition", identity.Name)
	}

	return client.CreatePaused(identity, definition.TypedSpec().DomainXML)
}

// removePausedDomain destroys the domain this host created for an offline migration: its guest never ran.
func (s *Service) removePausedDomain(ctx context.Context, identity domain.Domain) error {
	client, err := s.domains(ctx)
	if err != nil {
		return err
	}

	defer client.Close()

	return client.Remove(identity)
}

func (s *Service) migrateDomain(
	caller context.Context,
	m *sourceMigration,
	in *machine.VirtualMachineMigrateRequest,
	destination netip.Addr,
	dir string,
	identity domain.Domain,
	previous *hypervisor.VirtualMachinePowerOverride,
) error {
	work := context.Background()

	// canceling the session closes the connection to libvirt, which ends the call it is blocked in
	session, cancelSession := context.WithCancel(work)
	defer cancelSession()

	client, err := s.migrations(session)
	if err != nil {
		return errors.Join(status.Errorf(codes.Unavailable, "connect to the QEMU daemon: %v", err), s.restoreOverride(work, identity.Name, previous))
	}

	defer client.Close()

	// a caller which went away before the migration started gets none started: it may be withdrawing
	// the destination already
	if err = caller.Err(); err != nil {
		return errors.Join(status.FromContextError(err).Err(), s.restoreOverride(work, identity.Name, previous))
	}

	tunnel, err := s.openTunnel(work, in, destination, dir, previous)
	if err != nil {
		return err
	}

	defer tunnel.Close()

	if m.offline {
		if err = s.createPausedDomain(work, client, identity); err != nil {
			return errors.Join(status.Errorf(codes.Aborted, "create the paused domain: %v", err), s.restoreOverride(work, identity.Name, previous))
		}
	}

	if err = m.status.update(work, func(spec *hypervisor.VirtualMachineMigrationStatusSpec) {
		spec.Phase = hypervisorhelpers.VirtualMachineMigrationPhaseMigrating
	}); err != nil {
		s.logger.Warn("failed to publish the start of a virtual machine migration", zap.String("virtual_machine", identity.Name), zap.Error(err))
	}

	stopWatching := s.watchMigration(work, m, identity, in, cancelSession)

	err = client.Migrate(identity, migrateOptions(in, dir))

	stopWatching()

	if err != nil {
		return s.cleanupFailedMigration(work, m, identity, destination, previous, err)
	}

	// the guest runs on the destination: this host must not start it again, even after a reboot
	if err = s.markMigrated(identity.Name, destination, m.copies); err != nil {
		s.logger.Error("failed to record that a virtual machine was migrated away: it may start again here after a reboot",
			zap.String("virtual_machine", identity.Name), zap.Error(err))
	}

	s.logger.Info("virtual machine migrated", zap.String("virtual_machine", identity.Name), zap.Stringer("destination", destination))

	return nil
}
