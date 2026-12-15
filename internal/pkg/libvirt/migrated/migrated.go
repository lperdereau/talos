// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Package migrated records the virtual machines which were migrated away from this host.
//
// The record is a file for each virtual machine, which survives a reboot, unlike the power override
// which keeps the host from starting the guest again.
package migrated

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
)

// Marker says a virtual machine was migrated to a peer, at a time, with the volumes which were copied.
type Marker struct {
	Peer   netip.Addr
	At     time.Time
	Copies []Copy
}

// Copy names a volume which was copied to another one on the peer.
type Copy struct {
	SourcePool        string `json:"sourcePool"`
	SourceVolume      string `json:"sourceVolume"`
	DestinationPool   string `json:"destinationPool"`
	DestinationVolume string `json:"destinationVolume"`
}

// Write records the marker of a virtual machine durably, replacing the one there is.
func Write(dir, name string, marker Marker) error {
	if err := hypervisorhelpers.ValidateName(name); err != nil {
		return err
	}

	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("error creating %s: %w", dir, err)
	}

	temporary := filepath.Join(dir, "."+name+".tmp")

	content := marker.Peer.String() + "\n" + marker.At.UTC().Format(time.RFC3339) + "\n"

	if len(marker.Copies) > 0 {
		copies, err := json.Marshal(marker.Copies)
		if err != nil {
			return fmt.Errorf("error encoding the copies in the marker of virtual machine %q: %w", name, err)
		}

		content += string(copies) + "\n"
	}

	if err := writeSynced(temporary, []byte(content)); err != nil {
		return fmt.Errorf("error writing the marker of virtual machine %q: %w", name, err)
	}

	if err := os.Rename(temporary, filepath.Join(dir, name)); err != nil {
		return errors.Join(fmt.Errorf("error renaming the marker of virtual machine %q: %w", name, err), os.Remove(temporary))
	}

	return syncDirectory(dir)
}

func writeSynced(path string, content []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}

	_, err = file.Write(content)
	if err == nil {
		err = file.Sync()
	}

	return errors.Join(err, file.Close())
}

func syncDirectory(dir string) error {
	handle, err := os.Open(dir)
	if err != nil {
		return err
	}

	return errors.Join(handle.Sync(), handle.Close())
}

// Read returns the marker of a virtual machine, and whether there is one.
func Read(dir, name string) (Marker, bool, error) {
	if err := hypervisorhelpers.ValidateName(name); err != nil {
		return Marker{}, false, err
	}

	content, err := os.ReadFile(filepath.Join(dir, name))
	if errors.Is(err, os.ErrNotExist) {
		return Marker{}, false, nil
	}

	if err != nil {
		return Marker{}, false, fmt.Errorf("error reading the marker of virtual machine %q: %w", name, err)
	}

	lines := strings.Split(strings.TrimSpace(string(content)), "\n")
	if len(lines) != 2 && len(lines) != 3 {
		return Marker{}, false, fmt.Errorf("the marker of virtual machine %q has %d lines, expected 2 or 3", name, len(lines))
	}

	peer, err := netip.ParseAddr(lines[0])
	if err != nil {
		return Marker{}, false, fmt.Errorf("error parsing the peer in the marker of virtual machine %q: %w", name, err)
	}

	at, err := time.Parse(time.RFC3339, lines[1])
	if err != nil {
		return Marker{}, false, fmt.Errorf("error parsing the time in the marker of virtual machine %q: %w", name, err)
	}

	marker := Marker{Peer: peer, At: at}

	if len(lines) == 3 {
		if err = json.Unmarshal([]byte(lines[2]), &marker.Copies); err != nil {
			return Marker{}, false, fmt.Errorf("error parsing the copies in the marker of virtual machine %q: %w", name, err)
		}
	}

	return marker, true, nil
}

// Remove removes the marker of a virtual machine durably. A virtual machine with none is not an error.
func Remove(dir, name string) error {
	if err := hypervisorhelpers.ValidateName(name); err != nil {
		return err
	}

	err := os.Remove(filepath.Join(dir, name))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("error removing the marker of virtual machine %q: %w", name, err)
	}

	return syncDirectory(dir)
}

// Error says a virtual machine was migrated away from this host, and is not to be started here.
type Error struct {
	Name   string
	Marker Marker
}

// Error implements the error interface.
func (e *Error) Error() string {
	return fmt.Sprintf("virtual machine %q was migrated to %s at %s and that move was not finished: "+
		"finish it with talosctl hypervisor migrate, or start it here with talosctl hypervisor start",
		e.Name, e.Marker.Peer, e.Marker.At.UTC().Format(time.RFC3339))
}

// Check returns an *Error while a virtual machine has a marker.
func Check(dir, name string) error {
	marker, found, err := Read(dir, name)
	if err != nil {
		return err
	}

	if found {
		return &Error{Name: name, Marker: marker}
	}

	return nil
}
