// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisorhelpers

import (
	"errors"
	"fmt"
	"regexp"
)

const nilUUID = "00000000-0000-0000-0000-000000000000"

// canonicalUUIDPattern matches a UUID in its canonical lowercase form.
var canonicalUUIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// ValidateUUID checks that the UUID is a non-nil UUID in lowercase canonical form.
func ValidateUUID(value string) error {
	switch {
	case value == nilUUID:
		return errors.New("uuid must not be the nil UUID")
	case !canonicalUUIDPattern.MatchString(value):
		return fmt.Errorf("uuid %q must be a UUID in lowercase canonical form, such as c737f778-82a1-48dd-990b-67901031bcc5", value)
	}

	return nil
}
