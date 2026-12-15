// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisorhelpers_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
)

func TestValidateUUID(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		value    string
		expected string
	}{
		{value: "c737f778-82a1-48dd-990b-67901031bcc5"},
		{value: "00000000-0000-0000-0000-000000000001"},
		{value: "", expected: `uuid "" must be a UUID in lowercase canonical form`},
		{value: "00000000-0000-0000-0000-000000000000", expected: "uuid must not be the nil UUID"},
		{value: "C737F778-82A1-48DD-990B-67901031BCC5", expected: "lowercase canonical form"},
		{value: "c737f77882a148dd990b67901031bcc5", expected: "lowercase canonical form"},
		{value: "{c737f778-82a1-48dd-990b-67901031bcc5}", expected: "lowercase canonical form"},
		{value: "urn:uuid:c737f778-82a1-48dd-990b-67901031bcc5", expected: "lowercase canonical form"},
		{value: "c737f778-82a1-48dd-990b-67901031bcc", expected: "lowercase canonical form"},
		{value: "c737f778-82a1-48dd-990b-67901031bccg", expected: "lowercase canonical form"},
	} {
		t.Run(test.value, func(t *testing.T) {
			t.Parallel()

			err := hypervisorhelpers.ValidateUUID(test.value)
			if test.expected == "" {
				assert.NoError(t, err)

				return
			}

			assert.ErrorContains(t, err, test.expected)
		})
	}
}
