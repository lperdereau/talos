// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package migrated_test

import (
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/siderolabs/talos/internal/pkg/libvirt/migrated"
)

func TestMarker(t *testing.T) {
	t.Parallel()

	directory := filepath.Join(t.TempDir(), "migrated")
	marker := migrated.Marker{Peer: netip.MustParseAddr("2001:db8::2"), At: time.Date(2026, 12, 15, 10, 15, 0, 0, time.UTC)}

	_, found, err := migrated.Read(directory, "vm1")
	require.NoError(t, err)
	require.False(t, found)

	require.NoError(t, migrated.Write(directory, "vm1", marker))

	content, err := os.ReadFile(filepath.Join(directory, "vm1"))
	require.NoError(t, err)
	require.Equal(t, "2001:db8::2\n2026-12-15T10:15:00Z\n", string(content), "the peer and the time, one per line")

	read, found, err := migrated.Read(directory, "vm1")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, marker, read)

	entries, err := os.ReadDir(directory)
	require.NoError(t, err)
	require.Len(t, entries, 1, "no temporary file is left")

	require.NoError(t, migrated.Remove(directory, "vm1"))
	require.NoError(t, migrated.Remove(directory, "vm1"), "a virtual machine with no marker is not an error")

	_, found, err = migrated.Read(directory, "vm1")
	require.NoError(t, err)
	require.False(t, found)
}

func TestMarkerKeepsTheCopies(t *testing.T) {
	t.Parallel()

	directory := t.TempDir()
	marker := migrated.Marker{
		Peer: netip.MustParseAddr("192.0.2.2"),
		At:   time.Date(2026, 12, 15, 10, 15, 0, 0, time.UTC),
		Copies: []migrated.Copy{
			{SourcePool: "local", SourceVolume: "vm1__root.raw", DestinationPool: "local", DestinationVolume: "vm1__root.raw"},
			{SourcePool: "local", SourceVolume: "vm1__data\n.qcow2", DestinationPool: "fast", DestinationVolume: "vm1__data.qcow2"},
		},
	}

	require.NoError(t, migrated.Write(directory, "vm1", marker))

	content, err := os.ReadFile(filepath.Join(directory, "vm1"))
	require.NoError(t, err)
	require.Len(t, strings.Split(strings.TrimSpace(string(content)), "\n"), 3, "the copies are on a line of their own")

	read, found, err := migrated.Read(directory, "vm1")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, marker, read)
}

func TestMarkerWithoutCopiesStillReads(t *testing.T) {
	t.Parallel()

	directory := t.TempDir()

	// the format before the copies were recorded
	require.NoError(t, os.WriteFile(filepath.Join(directory, "vm1"), []byte("192.0.2.2\n2026-12-15T10:15:00Z\n"), 0o600))

	read, found, err := migrated.Read(directory, "vm1")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, migrated.Marker{Peer: netip.MustParseAddr("192.0.2.2"), At: time.Date(2026, 12, 15, 10, 15, 0, 0, time.UTC)}, read)
	require.Empty(t, read.Copies)
}

func TestMarkerRefusesWhatItCannotRead(t *testing.T) {
	t.Parallel()

	directory := t.TempDir()

	for name, content := range map[string]string{
		"one line":                    "192.0.2.2\n",
		"no address":                  "peer\n2026-12-15T10:15:00Z\n",
		"no time":                     "192.0.2.2\nlater\n",
		"copies which are not a list": "192.0.2.2\n2026-12-15T10:15:00Z\ncopies\n",
		"four lines":                  "192.0.2.2\n2026-12-15T10:15:00Z\n[]\n[]\n",
	} {
		require.NoError(t, os.WriteFile(filepath.Join(directory, "vm1"), []byte(content), 0o600), name)

		_, _, err := migrated.Read(directory, "vm1")
		require.Error(t, err, name)
	}

	_, _, err := migrated.Read(directory, "../vm1")
	require.Error(t, err)
}

func TestCheck(t *testing.T) {
	t.Parallel()

	directory := t.TempDir()

	require.NoError(t, migrated.Check(directory, "vm1"), "no marker")

	require.NoError(t, migrated.Write(directory, "vm1", migrated.Marker{
		Peer: netip.MustParseAddr("192.0.2.2"),
		At:   time.Date(2026, 12, 15, 10, 15, 0, 0, time.UTC),
	}))

	err := migrated.Check(directory, "vm1")
	require.EqualError(t, err, `virtual machine "vm1" was migrated to 192.0.2.2 at 2026-12-15T10:15:00Z and that move was not finished: `+
		`finish it with talosctl hypervisor migrate, or start it here with talosctl hypervisor start`)
	require.ErrorAs(t, err, new(*migrated.Error))

	require.NoError(t, migrated.Check(directory, "vm2"), "another virtual machine")
}
