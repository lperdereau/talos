// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisord

// Live migration between two hosts sharing the storage of a virtual machine.
//
// The destination is prepared first (MigrateIncoming): its power override says incoming, so it
// starts nothing, and a TCP port opens the tunnel (see migrate_tunnel.go). The source then migrates
// (Migrate): its override says migrated, so its controller leaves the domain alone while libvirt
// moves it. MigrateEnd ends the migration on each host.

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/cosi-project/runtime/pkg/state"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/siderolabs/talos/internal/pkg/libvirt/domain"
	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
)

const (
	// defaultIncomingWindow is how long a prepared host keeps its port open.
	defaultIncomingWindow = 15 * time.Minute

	// domainPowerStateTimeout bounds the wait for the domain spec to follow the power override.
	domainPowerStateTimeout = 30 * time.Second
)

// MigrateIncoming implements machine.HypervisorServiceServer.
func (s *Service) MigrateIncoming(ctx context.Context, in *machine.VirtualMachineMigrateIncomingRequest) (*machine.VirtualMachineMigrateIncomingResponse, error) {
	name := in.GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "virtual machine name is required")
	}

	if s.power == nil || s.dialDaemon == nil {
		return nil, status.Error(codes.Unimplemented, "virtual machine migration is not available")
	}

	unlock, err := s.lockVirtualMachine(ctx, name)
	if err != nil {
		return nil, err
	}

	defer unlock()

	return s.prepareIncoming(ctx, name, in.GetSourceAddress(), in.GetOffline())
}

func (s *Service) prepareIncoming(ctx context.Context, name, sourceAddress string, offline bool) (*machine.VirtualMachineMigrateIncomingResponse, error) {
	source, err := netip.ParseAddr(sourceAddress)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid source address: %v", err)
	}

	dir, err := s.migrationDirectory(name)
	if err != nil {
		return nil, err
	}

	if err = s.assertNotDeclared(ctx, name); err != nil {
		return nil, err
	}

	if err = s.removeMarker(name); err != nil {
		return nil, err
	}

	if err = s.writeOverride(ctx, name, hypervisor.VirtualMachinePowerOverrideSpec{PowerState: hypervisorhelpers.PowerStateIncoming.String()}); err != nil {
		return nil, err
	}

	port, identity, err := s.openIncoming(name, dir, source.Unmap())
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "open migration port: %v", err)
	}

	if _, err = s.beginMigrationStatus(ctx, name, hypervisor.VirtualMachineMigrationStatusSpec{
		Role:    hypervisorhelpers.VirtualMachineMigrationRoleDestination,
		Phase:   hypervisorhelpers.VirtualMachineMigrationPhasePreparing,
		Peer:    source.Unmap(),
		Started: s.clock.Now(),
		Offline: offline,
	}); err != nil {
		s.endIncoming(name)

		return nil, status.Error(codes.Internal, err.Error())
	}

	return &machine.VirtualMachineMigrateIncomingResponse{
		Port:        uint32(port),
		Certificate: identity.certificate,
		Token:       identity.token,
	}, nil
}

func (s *Service) assertNotDeclared(ctx context.Context, name string) error {
	_, err := safe.StateGetByID[*hypervisor.VirtualMachineSpec](ctx, s.power, name)
	if state.IsNotFoundError(err) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("error reading virtual machine spec: %w", err)
	}

	override, err := safe.StateGetByID[*hypervisor.VirtualMachinePowerOverride](ctx, s.power, name)
	if err != nil || override.TypedSpec().PowerState != hypervisorhelpers.PowerStateIncoming.String() {
		return status.Errorf(codes.FailedPrecondition, "virtual machine %q is already declared on this host", name)
	}

	return nil
}

func migrateOptions(in *machine.VirtualMachineMigrateRequest, dir string) domain.MigrateOptions {
	return domain.MigrateOptions{
		DestinationURI: "qemu+unix:///system?socket=" + filepath.Join(dir, driverSocket),
		MigrationURI:   "unix://" + filepath.Join(dir, qemuSocket),
		AllowUnsafe:    in.GetAllowUnsafe(),

		BandwidthMiBPerSecond: in.GetBandwidthMibPerSecond(),
		MaxDowntimeMs:         in.GetMaxDowntimeMs(),

		DestinationXML: in.GetDestinationDomainXml(),
		DisksURI:       "unix://" + filepath.Join(dir, disksSocket),
		CopyPaths:      in.GetCopyDiskPaths(),
		Offline:        in.GetOffline(),
	}
}

func (s *Service) previousOverride(ctx context.Context, name string) (*hypervisor.VirtualMachinePowerOverride, error) {
	previous, err := safe.StateGetByID[*hypervisor.VirtualMachinePowerOverride](ctx, s.power, name)
	if err != nil && !state.IsNotFoundError(err) {
		return nil, fmt.Errorf("error reading power override: %w", err)
	}

	return previous, nil
}

func (s *Service) writeMigratedOverride(ctx context.Context, name string, previous *hypervisor.VirtualMachinePowerOverride) error {
	if err := s.writeOverride(ctx, name, hypervisor.VirtualMachinePowerOverrideSpec{PowerState: hypervisorhelpers.PowerStateMigrated.String()}); err != nil {
		return err
	}

	if err := s.waitDomainPowerState(ctx, name, hypervisorhelpers.PowerStateMigrated.String()); err != nil {
		return errors.Join(err, s.restoreOverride(ctx, name, previous))
	}

	return nil
}

func validateMigrate(in *machine.VirtualMachineMigrateRequest) (netip.Addr, error) {
	if in.GetName() == "" {
		return netip.Addr{}, status.Error(codes.InvalidArgument, "virtual machine name is required")
	}

	destination, err := netip.ParseAddr(in.GetDestinationAddress())
	if err != nil {
		return netip.Addr{}, status.Errorf(codes.InvalidArgument, "invalid destination address: %v", err)
	}

	if in.GetDestinationPort() == 0 || in.GetDestinationPort() > 65535 {
		return netip.Addr{}, status.Error(codes.InvalidArgument, "invalid destination port")
	}

	if len(in.GetToken()) != tokenSize {
		return netip.Addr{}, status.Error(codes.InvalidArgument, "the token of the destination is required")
	}

	if _, err = x509.ParseCertificate(in.GetDestinationCertificate()); err != nil {
		return netip.Addr{}, status.Errorf(codes.InvalidArgument, "invalid destination certificate: %v", err)
	}

	if !validTimeout(in.GetProgressTimeout()) || !validTimeout(in.GetCompletionTimeout()) {
		return netip.Addr{}, status.Error(codes.InvalidArgument, "the timeouts must not be negative")
	}

	if !namedCopies(in.GetCopies()) {
		return netip.Addr{}, status.Error(codes.InvalidArgument, "a copy names the pool and the volume it is copied from and to")
	}

	return destination, nil
}

func namedCopies(copies []*machine.VirtualMachineDiskCopy) bool {
	return !slices.ContainsFunc(copies, func(copied *machine.VirtualMachineDiskCopy) bool {
		return copied.GetSource().GetPool() == "" || copied.GetSource().GetName() == "" ||
			copied.GetDestination().GetPool() == "" || copied.GetDestination().GetName() == ""
	})
}

func validTimeout(timeout *durationpb.Duration) bool {
	return timeout == nil || (timeout.CheckValid() == nil && timeout.AsDuration() >= 0)
}

func (s *Service) checkMigrate(in *machine.VirtualMachineMigrateRequest) (netip.Addr, string, error) {
	destination, err := validateMigrate(in)
	if err != nil {
		return netip.Addr{}, "", err
	}

	if s.power == nil || s.migrations == nil {
		return netip.Addr{}, "", status.Error(codes.Unimplemented, "virtual machine migration is not available")
	}

	dir, err := s.migrationDirectory(in.GetName())
	if err != nil {
		return netip.Addr{}, "", err
	}

	return destination, dir, nil
}

func (s *Service) openTunnel(
	ctx context.Context,
	in *machine.VirtualMachineMigrateRequest,
	destination netip.Addr,
	dir string,
	previous *hypervisor.VirtualMachinePowerOverride,
) (*sourceTunnel, error) {
	endpoint := net.JoinHostPort(destination.Unmap().String(), strconv.Itoa(int(in.GetDestinationPort())))

	tunnel, err := openSourceTunnel(ctx, s.logger, dir, endpoint, in.GetDestinationCertificate(), in.GetToken())
	if err != nil {
		return nil, errors.Join(status.Errorf(codes.Unavailable, "open the migration tunnel: %v", err), s.restoreOverride(ctx, in.GetName(), previous))
	}

	return tunnel, nil
}

// MigrateAbort implements machine.HypervisorServiceServer.
//
// It does not take the lock of the virtual machine: the migration which holds it is the one it fails.
func (s *Service) MigrateAbort(ctx context.Context, in *machine.VirtualMachineMigrateAbortRequest) (*machine.VirtualMachineMigrateAbortResponse, error) {
	name := in.GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "virtual machine name is required")
	}

	if s.power == nil || s.domains == nil || s.migrations == nil {
		return nil, status.Error(codes.Unimplemented, "virtual machine migration is not available")
	}

	migration := s.runningMigration(name)
	if migration == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "virtual machine %q is not being migrated from this host", name)
	}

	if err := migration.abort(ctx, s, "aborted on request"); err != nil {
		return nil, err
	}

	s.logger.Info("virtual machine migration aborted", zap.String("virtual_machine", name))

	return &machine.VirtualMachineMigrateAbortResponse{}, nil
}

// MigrateEnd implements machine.HypervisorServiceServer.
func (s *Service) MigrateEnd(ctx context.Context, in *machine.VirtualMachineMigrateEndRequest) (*machine.VirtualMachineMigrateEndResponse, error) {
	name := in.GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "virtual machine name is required")
	}

	if s.power == nil {
		return nil, status.Error(codes.Unimplemented, "virtual machine migration is not available")
	}

	dir, err := s.migrationDirectory(name)
	if err != nil {
		return nil, err
	}

	unlock, err := s.lockVirtualMachine(ctx, name)
	if err != nil {
		return nil, err
	}

	defer unlock()

	declared, err := s.declared(ctx, name)
	if err != nil {
		return nil, err
	}

	retiring, remove, err := s.checkEnd(ctx, name, in.GetRetiredVolumes(), declared)
	if err != nil {
		return nil, err
	}

	if err = s.endHere(ctx, name, dir, remove); err != nil {
		return nil, err
	}

	if declared {
		return &machine.VirtualMachineMigrateEndResponse{}, nil
	}

	return s.retireEnded(name, retiring)
}

// checkEnd refuses what is not to be done while this host declares the virtual machine, before anything changes, and returns the
// volumes to retire and whether the power override is the migration's to remove.
func (s *Service) checkEnd(ctx context.Context, name string, volumes []*machine.VirtualMachineVolume, declared bool) ([]retiredVolume, bool, error) {
	retiring, err := s.retiredVolumes(ctx, name, volumes)
	if err != nil {
		return nil, false, err
	}

	if declared && len(retiring) > 0 {
		return nil, false, status.Errorf(codes.FailedPrecondition, "virtual machine %q is still declared on this host: its volumes are not retired", name)
	}

	remove, err := s.isMigrationOverride(ctx, name, declared)

	return retiring, remove, err
}

func (s *Service) endHere(ctx context.Context, name, dir string, remove bool) error {
	s.endIncoming(name)
	removeMigrationDirectory(s.logger, dir)

	if err := s.removeMigrationStatus(ctx, name); err != nil {
		return err
	}

	if remove {
		return s.restoreOverride(ctx, name, nil)
	}

	return nil
}

// retireEnded removes the mark of a virtual machine which is not declared here any more, and retires its volumes.
func (s *Service) retireEnded(name string, volumes []retiredVolume) (*machine.VirtualMachineMigrateEndResponse, error) {
	if err := s.removeMarker(name); err != nil {
		return nil, err
	}

	retired, err := s.retire(volumes)
	if err != nil {
		return nil, err
	}

	return &machine.VirtualMachineMigrateEndResponse{Retired: retired}, nil
}

// isMigrationOverride reports whether the override of a virtual machine is a migration's to remove,
// and refuses the migrated one while the virtual machine is declared on this host.
func (s *Service) isMigrationOverride(ctx context.Context, name string, declared bool) (bool, error) {
	override, err := s.previousOverride(ctx, name)
	if err != nil || override == nil {
		return false, err
	}

	switch override.TypedSpec().PowerState {
	case hypervisorhelpers.PowerStateIncoming.String():
		return true, nil
	case hypervisorhelpers.PowerStateMigrated.String():
		if declared {
			return false, status.Errorf(codes.FailedPrecondition, "virtual machine %q is still declared on this host", name)
		}

		return true, nil
	default:
		// an override of a virtual machine which left has nothing to override any more
		return !declared, nil
	}
}

func (s *Service) declared(ctx context.Context, name string) (bool, error) {
	_, err := safe.StateGetByID[*hypervisor.VirtualMachineSpec](ctx, s.power, name)
	if state.IsNotFoundError(err) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("error reading virtual machine spec: %w", err)
	}

	return true, nil
}

func (s *Service) abortMigration(ctx context.Context, name string) error {
	identity, err := domainIdentity(ctx, s.power, name)
	if err != nil {
		return err
	}

	client, err := s.domains(ctx)
	if err != nil {
		return status.Errorf(codes.Unavailable, "connect to the QEMU daemon: %v", err)
	}

	defer client.Close()

	if err = client.AbortMigration(identity); err != nil {
		if errors.Is(err, domain.ErrNoMigration) || errors.Is(err, domain.ErrDomainNotRunning) {
			return status.Errorf(codes.FailedPrecondition, "virtual machine %q: %v", name, err)
		}

		return status.Errorf(codes.Unknown, "abort the migration: %v", err)
	}

	return nil
}

// a failure reported by libvirt does not prove the guest stayed: only a domain still here is given
// back to the controller, one which is gone keeps the migrated override so that this host does not
// start it while it may be running on the destination.
func (s *Service) cleanupFailedMigration(
	ctx context.Context,
	m *sourceMigration,
	identity domain.Domain,
	destination netip.Addr,
	previous *hypervisor.VirtualMachinePowerOverride,
	cause error,
) error {
	if reason := m.abortReason(); reason != "" {
		cause = fmt.Errorf("%s: %w", reason, cause)
	}

	here, err := s.domainHere(ctx, identity)
	if err != nil {
		return status.Errorf(codes.Unknown, "migrate virtual machine: %v; cannot tell whether it is still on this host: %v", cause, err)
	}

	if !here {
		message := fmt.Sprintf("migrate virtual machine: %v; it is no longer on this host and may be running on the destination", cause)

		if err = s.markMigrated(identity.Name, destination, m.copies); err != nil {
			message += fmt.Sprintf("; it may start again here after a reboot: %v", err)
		}

		return status.Error(codes.Unknown, message)
	}

	failure := status.Errorf(codes.Aborted, "migrate virtual machine: %v", cause)

	// the guest of a paused domain never ran: nothing is lost with it, and the controller leaves it alone until it is gone
	if m.offline {
		if err = s.removePausedDomain(ctx, identity); err != nil {
			return errors.Join(failure, fmt.Errorf("error destroying the paused domain, which stays under the migrated override: %w", err))
		}
	}

	return errors.Join(failure, s.restoreOverride(ctx, identity.Name, previous))
}

func (s *Service) domainHere(ctx context.Context, identity domain.Domain) (bool, error) {
	if s.domains == nil {
		return false, errors.New("no domain connector")
	}

	client, err := s.domains(ctx)
	if err != nil {
		return false, err
	}

	defer client.Close()

	domains, err := client.Domains()
	if err != nil {
		return false, err
	}

	for _, d := range domains {
		if d.Name == identity.Name {
			return true, nil
		}
	}

	return false, nil
}

func (s *Service) writeOverride(ctx context.Context, name string, spec hypervisor.VirtualMachinePowerOverrideSpec) error {
	s.powerMu.Lock()
	defer s.powerMu.Unlock()

	if err := safe.StateModify(ctx, s.power, hypervisor.NewVirtualMachinePowerOverride(hypervisor.NamespaceName, name),
		func(res *hypervisor.VirtualMachinePowerOverride) error {
			*res.TypedSpec() = spec

			return nil
		}); err != nil {
		return fmt.Errorf("error writing power override of virtual machine %q: %w", name, err)
	}

	return nil
}

func (s *Service) restoreOverride(ctx context.Context, name string, previous *hypervisor.VirtualMachinePowerOverride) error {
	if previous != nil {
		return s.writeOverride(ctx, name, *previous.TypedSpec())
	}

	s.powerMu.Lock()
	defer s.powerMu.Unlock()

	override := hypervisor.NewVirtualMachinePowerOverride(hypervisor.NamespaceName, name)
	if err := s.power.Destroy(ctx, override.Metadata()); err != nil && !state.IsNotFoundError(err) {
		return fmt.Errorf("error removing power override of virtual machine %q: %w", name, err)
	}

	return nil
}

func (s *Service) waitDomainPowerState(ctx context.Context, name, powerState string) error {
	ctx, cancel := context.WithTimeout(ctx, domainPowerStateTimeout)
	defer cancel()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		spec, err := safe.StateGetByID[*hypervisor.VirtualMachineDomainSpec](ctx, s.power, name)
		if err == nil && spec.TypedSpec().PowerState == powerState {
			return nil
		}

		select {
		case <-ctx.Done():
			return status.Errorf(codes.DeadlineExceeded, "virtual machine domain did not reach %s", powerState)
		case <-ticker.C:
		}
	}
}
