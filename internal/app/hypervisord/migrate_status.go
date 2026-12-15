// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisord

import (
	"context"
	"fmt"
	"sync"

	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/cosi-project/runtime/pkg/state"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/api/resource/definitions/enums"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
)

// migrationStatus publishes the VirtualMachineMigrationStatus of one side of a migration.
type migrationStatus struct {
	resources state.State
	name      string

	mu      sync.Mutex
	spec    hypervisor.VirtualMachineMigrationStatusSpec
	changed chan struct{}
	stopped bool
}

func newMigrationStatus(resources state.State, name string) *migrationStatus {
	return &migrationStatus{resources: resources, name: name, changed: make(chan struct{})}
}

// update changes the status and publishes it, unless it ended or was stopped.
func (m *migrationStatus) update(ctx context.Context, change func(*hypervisor.VirtualMachineMigrationStatusSpec)) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.stopped || m.spec.Phase.Terminal() {
		return nil
	}

	change(&m.spec)

	close(m.changed)
	m.changed = make(chan struct{})

	if err := safe.StateModify(ctx, m.resources, hypervisor.NewVirtualMachineMigrationStatus(hypervisor.NamespaceName, m.name),
		func(res *hypervisor.VirtualMachineMigrationStatus) error {
			*res.TypedSpec() = m.spec

			return nil
		}); err != nil {
		return fmt.Errorf("error publishing the migration status of virtual machine %q: %w", m.name, err)
	}

	return nil
}

// snapshot returns the status, and a channel which closes when it changes.
func (m *migrationStatus) snapshot() (hypervisor.VirtualMachineMigrationStatusSpec, <-chan struct{}) {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.spec, m.changed
}

func (m *migrationStatus) stop(ctx context.Context, remove bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.stopped = true

	if !remove {
		return nil
	}

	err := m.resources.Destroy(ctx, hypervisor.NewVirtualMachineMigrationStatus(hypervisor.NamespaceName, m.name).Metadata())
	if err != nil && !state.IsNotFoundError(err) {
		return fmt.Errorf("error removing the migration status of virtual machine %q: %w", m.name, err)
	}

	return nil
}

func (s *Service) beginMigrationStatus(ctx context.Context, name string, spec hypervisor.VirtualMachineMigrationStatusSpec) (*migrationStatus, error) {
	status := newMigrationStatus(s.power, name)

	s.statusesMu.Lock()
	previous := s.statuses[name]
	s.statuses[name] = status
	s.statusesMu.Unlock()

	if previous != nil {
		if err := previous.stop(ctx, false); err != nil {
			return nil, err
		}
	}

	if err := status.update(ctx, func(current *hypervisor.VirtualMachineMigrationStatusSpec) { *current = spec }); err != nil {
		return nil, err
	}

	return status, nil
}

func (s *Service) migrationStatus(name string) *migrationStatus {
	s.statusesMu.Lock()
	defer s.statusesMu.Unlock()

	return s.statuses[name]
}

func (s *Service) removeMigrationStatus(ctx context.Context, name string) error {
	s.statusesMu.Lock()
	status := s.statuses[name]
	delete(s.statuses, name)
	s.statusesMu.Unlock()

	if status == nil {
		status = newMigrationStatus(s.power, name)
	}

	return status.stop(ctx, true)
}

func migrateResponse(spec hypervisor.VirtualMachineMigrationStatusSpec) *machine.VirtualMachineMigrateResponse {
	return &machine.VirtualMachineMigrateResponse{
		Phase:                     enums.HypervisorhelpersVirtualMachineMigrationPhase(spec.Phase),
		Memory:                    dataProgress(spec.Memory.Data),
		MemoryPass:                spec.Memory.Pass,
		MemoryDirtyBytesPerSecond: spec.Memory.DirtyBytesPerSecond,
		Disks:                     dataProgress(spec.Disks),
		Downtime:                  durationpb.New(spec.Downtime),
		Elapsed:                   durationpb.New(spec.Elapsed),
	}
}

func dataProgress(data hypervisor.VirtualMachineMigrationDataSpec) *machine.VirtualMachineMigrateDataProgress {
	return &machine.VirtualMachineMigrateDataProgress{
		Total:          data.Total,
		Processed:      data.Processed,
		Remaining:      data.Remaining,
		BytesPerSecond: data.BytesPerSecond,
	}
}
