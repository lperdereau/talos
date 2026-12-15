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

func TestPowerStateMigrationValues(t *testing.T) {
	t.Parallel()

	// published numbers do not change: the migration states are appended
	assert.Equal(t, 1, int(hypervisorhelpers.PowerStateRunning))
	assert.Equal(t, 2, int(hypervisorhelpers.PowerStateStopped))
	assert.Equal(t, 3, int(hypervisorhelpers.PowerStateSuspended))
	assert.Equal(t, 4, int(hypervisorhelpers.PowerStateIncoming))
	assert.Equal(t, 5, int(hypervisorhelpers.PowerStateMigrated))

	for _, state := range []hypervisorhelpers.PowerState{hypervisorhelpers.PowerStateIncoming, hypervisorhelpers.PowerStateMigrated} {
		parsed, err := hypervisorhelpers.PowerStateString(state.String())
		require.NoError(t, err)
		assert.Equal(t, state, parsed)
	}

	assert.Equal(t, "incoming", hypervisorhelpers.PowerStateIncoming.String())
	assert.Equal(t, "migrated", hypervisorhelpers.PowerStateMigrated.String())
}
