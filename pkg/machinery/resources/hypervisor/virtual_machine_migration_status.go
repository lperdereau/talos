// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisor

import (
	"net/netip"
	"time"

	"github.com/cosi-project/runtime/pkg/resource"
	"github.com/cosi-project/runtime/pkg/resource/meta"
	"github.com/cosi-project/runtime/pkg/resource/protobuf"
	"github.com/cosi-project/runtime/pkg/resource/typed"

	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
	"github.com/siderolabs/talos/pkg/machinery/proto"
)

// VirtualMachineMigrationStatusType is the type of the VirtualMachineMigrationStatus resource.
const VirtualMachineMigrationStatusType = resource.Type("VirtualMachineMigrationStatuses.hypervisor.talos.dev")

// VirtualMachineMigrationStatus reports the migration of a virtual machine, as seen from the host it is on.
type VirtualMachineMigrationStatus = typed.Resource[VirtualMachineMigrationStatusSpec, VirtualMachineMigrationStatusExtension]

// VirtualMachineMigrationStatusSpec describes a migration on the source or the destination host.
//
//gotagsrewrite:gen
type VirtualMachineMigrationStatusSpec struct {
	// Role is the side of the migration this host is on.
	Role hypervisorhelpers.VirtualMachineMigrationRole `yaml:"role" protobuf:"1"`
	// Phase is how far the migration has gone on this host.
	Phase hypervisorhelpers.VirtualMachineMigrationPhase `yaml:"phase" protobuf:"2"`
	// Peer is the address of the other host.
	Peer netip.Addr `yaml:"peer" protobuf:"3"`
	// Started is when the migration began on this host.
	Started time.Time `yaml:"started,omitempty" protobuf:"4"`
	// Finished is when the migration ended on this host.
	Finished time.Time `yaml:"finished,omitempty" protobuf:"5"`
	// MaxDowntime is the longest pause of the guest the migration was asked for, zero for libvirt's default.
	MaxDowntime time.Duration `yaml:"maxDowntime,omitempty" protobuf:"6"`
	// BandwidthMiBPerSecond is the bandwidth limit of the migration, zero for none.
	BandwidthMiBPerSecond uint64 `yaml:"bandwidthMiBPerSecond,omitempty" protobuf:"7"`
	// Memory is the progress of the guest memory.
	Memory VirtualMachineMigrationMemorySpec `yaml:"memory" protobuf:"8"`
	// Disks is the progress of the disks which are copied.
	Disks VirtualMachineMigrationDataSpec `yaml:"disks" protobuf:"9"`
	// Downtime is the pause of the guest: the expected one while the migration runs on the source, the measured one on the destination once it completed.
	Downtime time.Duration `yaml:"downtime,omitempty" protobuf:"10"`
	// Elapsed is how long the migration lasted, or has lasted so far.
	Elapsed time.Duration `yaml:"elapsed,omitempty" protobuf:"11"`
	// Error is why the migration failed or was aborted.
	Error string `yaml:"error,omitempty" protobuf:"12"`
	// Copies are the volumes the migration copies, which the source host keeps in its mark once the migration completed.
	Copies []VirtualMachineMigrationCopySpec `yaml:"copies,omitempty" protobuf:"13"`
	// Offline says the guest never runs during the migration: its domain moves paused, and is destroyed on the destination.
	Offline bool `yaml:"offline,omitempty" protobuf:"14"`
}

// VirtualMachineMigrationCopySpec names a volume which a migration copies to another volume, on the destination.
//
//gotagsrewrite:gen
type VirtualMachineMigrationCopySpec struct {
	SourcePool        string `yaml:"sourcePool" protobuf:"1"`
	SourceVolume      string `yaml:"sourceVolume" protobuf:"2"`
	DestinationPool   string `yaml:"destinationPool" protobuf:"3"`
	DestinationVolume string `yaml:"destinationVolume" protobuf:"4"`
}

// VirtualMachineMigrationDataSpec counts the bytes of one kind of data a migration transfers.
//
//gotagsrewrite:gen
type VirtualMachineMigrationDataSpec struct {
	Total          uint64 `yaml:"total" protobuf:"1"`
	Processed      uint64 `yaml:"processed" protobuf:"2"`
	Remaining      uint64 `yaml:"remaining" protobuf:"3"`
	BytesPerSecond uint64 `yaml:"bytesPerSecond" protobuf:"4"`
}

// VirtualMachineMigrationMemorySpec counts the guest memory a migration transfers.
//
//gotagsrewrite:gen
type VirtualMachineMigrationMemorySpec struct {
	Data VirtualMachineMigrationDataSpec `yaml:"data" protobuf:"1"`
	// Pass is the pass over the memory, which starts again for the pages the guest dirtied.
	Pass uint64 `yaml:"pass" protobuf:"2"`
	// DirtyBytesPerSecond is the memory the guest dirties.
	DirtyBytesPerSecond uint64 `yaml:"dirtyBytesPerSecond" protobuf:"3"`
}

// NewVirtualMachineMigrationStatus initializes a VirtualMachineMigrationStatus resource.
func NewVirtualMachineMigrationStatus(namespace resource.Namespace, id resource.ID) *VirtualMachineMigrationStatus {
	return typed.NewResource[VirtualMachineMigrationStatusSpec, VirtualMachineMigrationStatusExtension](
		resource.NewMetadata(namespace, VirtualMachineMigrationStatusType, id, resource.VersionUndefined),
		VirtualMachineMigrationStatusSpec{},
	)
}

// VirtualMachineMigrationStatusExtension is auxiliary resource data for VirtualMachineMigrationStatus.
type VirtualMachineMigrationStatusExtension struct{}

// ResourceDefinition implements meta.ResourceDefinitionProvider.
func (VirtualMachineMigrationStatusExtension) ResourceDefinition() meta.ResourceDefinitionSpec {
	return meta.ResourceDefinitionSpec{
		Type:             VirtualMachineMigrationStatusType,
		Aliases:          []resource.Type{"vmmigration"},
		DefaultNamespace: NamespaceName,
		PrintColumns: []meta.PrintColumn{
			{Name: "Role", JSONPath: "{.role}"},
			{Name: "Phase", JSONPath: "{.phase}"},
			{Name: "Peer", JSONPath: "{.peer}"},
			{Name: "Processed", JSONPath: "{.memory.data.processed}"},
			{Name: "Total", JSONPath: "{.memory.data.total}"},
			{Name: "Downtime", JSONPath: "{.downtime}"},
			{Name: "Error", JSONPath: "{.error}"},
		},
	}
}

func init() {
	proto.RegisterDefaultTypes()

	if err := protobuf.RegisterDynamic(VirtualMachineMigrationStatusType, &VirtualMachineMigrationStatus{}); err != nil {
		panic(err)
	}
}
