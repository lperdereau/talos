// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisord

import (
	"context"
	"fmt"
	"net/netip"
	"time"

	"github.com/cosi-project/runtime/pkg/resource"
	"github.com/cosi-project/runtime/pkg/state"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/siderolabs/talos/internal/pkg/libvirt/migrated"
	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
)

// restartMarkerWatchDelay is how long Run waits before it watches again after a failure.
const restartMarkerWatchDelay = time.Second

// Run writes the migrated power override again for every virtual machine which was migrated away, when
// this host declares it and holds no override for it: a reboot drops the override, and with it the
// only thing which keeps this host from starting a guest which runs elsewhere. It returns when ctx is done.
func (s *Service) Run(ctx context.Context) {
	if s.power == nil {
		return
	}

	for ctx.Err() == nil {
		if err := s.watchMigrated(ctx); err != nil && ctx.Err() == nil {
			s.logger.Warn("failed to watch the virtual machines which were migrated away", zap.Error(err))
		}

		select {
		case <-ctx.Done():
		case <-s.clock.After(restartMarkerWatchDelay):
		}
	}
}

func (s *Service) watchMigrated(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	events := make(chan state.Event)

	// the marks are on /var, which may be mounted after the specs are created: a domain spec is only rendered once
	// the disks are ready, so later, and before the virtual machine can be started
	for _, kind := range []resource.Kind{
		hypervisor.NewVirtualMachineSpec(hypervisor.NamespaceName, "").Metadata(),
		hypervisor.NewVirtualMachineDomainSpec(hypervisor.NamespaceName, "").Metadata(),
	} {
		if err := s.power.WatchKind(ctx, kind, events, state.WithBootstrapContents(true)); err != nil {
			return fmt.Errorf("error watching %s: %w", kind.Type(), err)
		}
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case event := <-events:
			switch event.Type {
			case state.Errored:
				return event.Error
			case state.Created, state.Updated:
				if err := s.restoreMigrated(ctx, event.Resource.Metadata().ID()); err != nil {
					s.logger.Warn("failed to restore the migrated power override", zap.String("virtual_machine", event.Resource.Metadata().ID()), zap.Error(err))
				}
			case state.Destroyed, state.Bootstrapped, state.Noop:
			}
		}
	}
}

func (s *Service) restoreMigrated(ctx context.Context, name string) error {
	found, err := s.marked(name)
	if err != nil {
		return err
	}

	if !found {
		return nil
	}

	unlock, err := s.lockVirtualMachine(ctx, name)
	if err != nil {
		return err
	}

	defer unlock()

	// a start or the end of a migration may have removed it while waiting for the lock
	found, err = s.marked(name)
	if err != nil {
		return err
	}

	if !found {
		return nil
	}

	previous, err := s.previousOverride(ctx, name)
	if err != nil {
		return err
	}

	if previous != nil {
		return nil
	}

	declared, err := s.declared(ctx, name)
	if err != nil {
		return err
	}

	if !declared {
		return nil
	}

	return s.writeOverride(ctx, name, hypervisor.VirtualMachinePowerOverrideSpec{PowerState: hypervisorhelpers.PowerStateMigrated.String()})
}

func (s *Service) marked(name string) (bool, error) {
	_, found, err := migrated.Read(s.migratedBase, name)

	return found, err
}

func (s *Service) markMigrated(name string, destination netip.Addr) error {
	return migrated.Write(s.migratedBase, name, migrated.Marker{Peer: destination.Unmap(), At: s.clock.Now()})
}

// removeMarker removes the mark of a virtual machine which this host may run again.
func (s *Service) removeMarker(name string) error {
	// a name which is not valid has no mark
	if hypervisorhelpers.ValidateName(name) == nil {
		if err := migrated.Remove(s.migratedBase, name); err != nil {
			return status.Error(codes.Internal, err.Error())
		}
	}

	return nil
}
