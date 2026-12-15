// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisorhelpers_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
)

func TestVirtualMachineMigrationPhaseNames(t *testing.T) {
	t.Parallel()

	assert.Equal(t, hypervisorhelpers.UnknownName, hypervisorhelpers.VirtualMachineMigrationPhaseUnknown.String())
	assert.Equal(t, hypervisorhelpers.UnknownName, hypervisorhelpers.VirtualMachineMigrationRoleUnknown.String())

	for phase, name := range map[hypervisorhelpers.VirtualMachineMigrationPhase]string{
		hypervisorhelpers.VirtualMachineMigrationPhasePreparing: "preparing",
		hypervisorhelpers.VirtualMachineMigrationPhaseMigrating: "migrating",
		hypervisorhelpers.VirtualMachineMigrationPhaseCompleted: "completed",
		hypervisorhelpers.VirtualMachineMigrationPhaseFailed:    "failed",
		hypervisorhelpers.VirtualMachineMigrationPhaseAborted:   "aborted",
	} {
		parsed, err := hypervisorhelpers.VirtualMachineMigrationPhaseString(name)
		require.NoError(t, err)
		assert.Equal(t, phase, parsed)
	}

	for role, name := range map[hypervisorhelpers.VirtualMachineMigrationRole]string{
		hypervisorhelpers.VirtualMachineMigrationRoleSource:      "source",
		hypervisorhelpers.VirtualMachineMigrationRoleDestination: "destination",
	} {
		parsed, err := hypervisorhelpers.VirtualMachineMigrationRoleString(name)
		require.NoError(t, err)
		assert.Equal(t, role, parsed)
	}
}

func TestVirtualMachineMigrationPhaseTerminal(t *testing.T) {
	t.Parallel()

	for _, phase := range hypervisorhelpers.VirtualMachineMigrationPhaseValues() {
		ended := phase == hypervisorhelpers.VirtualMachineMigrationPhaseCompleted ||
			phase == hypervisorhelpers.VirtualMachineMigrationPhaseFailed ||
			phase == hypervisorhelpers.VirtualMachineMigrationPhaseAborted

		assert.Equal(t, ended, phase.Terminal(), phase.String())
	}
}
