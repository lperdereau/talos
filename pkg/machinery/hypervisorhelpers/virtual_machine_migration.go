// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisorhelpers

// VirtualMachineMigrationRole is the side of a migration a host is on.
type VirtualMachineMigrationRole int

// Virtual machine migration roles.
//
//structprotogen:gen_enum
const (
	VirtualMachineMigrationRoleUnknown     VirtualMachineMigrationRole = iota // unknown
	VirtualMachineMigrationRoleSource                                         // source
	VirtualMachineMigrationRoleDestination                                    // destination
)

// VirtualMachineMigrationPhase is how far a migration has gone on a host.
type VirtualMachineMigrationPhase int

// Virtual machine migration phases.
//
//structprotogen:gen_enum
const (
	VirtualMachineMigrationPhaseUnknown   VirtualMachineMigrationPhase = iota // unknown
	VirtualMachineMigrationPhasePreparing                                     // preparing
	VirtualMachineMigrationPhaseMigrating                                     // migrating
	VirtualMachineMigrationPhaseCompleted                                     // completed
	VirtualMachineMigrationPhaseFailed                                        // failed
	VirtualMachineMigrationPhaseAborted                                       // aborted
)

// Terminal tells whether the migration has ended in this phase.
func (p VirtualMachineMigrationPhase) Terminal() bool {
	switch p {
	case VirtualMachineMigrationPhaseCompleted, VirtualMachineMigrationPhaseFailed, VirtualMachineMigrationPhaseAborted:
		return true
	case VirtualMachineMigrationPhaseUnknown, VirtualMachineMigrationPhasePreparing, VirtualMachineMigrationPhaseMigrating:
		return false
	default:
		return false
	}
}
