// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package domain

import (
	"errors"
	"fmt"

	"github.com/digitalocean/go-libvirt"
)

// MigrateOptions says where a live migration goes.
type MigrateOptions struct {
	// DestinationURI is the libvirt URI of the destination daemon, which the source daemon opens
	// itself: a UNIX socket, such as qemu+unix:///system?socket=/run/libvirt/migration/vm1/driver.sock,
	// which something else forwards to the destination.
	DestinationURI string
	// MigrationURI is the UNIX socket the source QEMU sends the guest state to, such as
	// unix:///run/libvirt/migration/vm1/qemu.sock: the destination QEMU listens on the same path.
	MigrationURI string
	// AllowUnsafe lets libvirt migrate disks it does not consider safe to share.
	AllowUnsafe bool
	// BandwidthMiBPerSecond limits the bandwidth in MiB/s; zero means no limit.
	BandwidthMiBPerSecond uint64
	// MaxDowntimeMs is the longest the guest may be paused at the end, in milliseconds; zero keeps
	// the default of libvirt.
	MaxDowntimeMs uint64
}

// ErrNoMigration is returned when there is no migration to abort.
var ErrNoMigration = errors.New("no migration is under way")

// Migrate moves a claimed running domain, live, to another host's QEMU daemon.
//
// The disks are not copied: libvirt checks that they are on shared storage unless AllowUnsafe is
// set. The domain is transient on both ends, so it is gone from this host once the migration completes.
func (c *client) Migrate(d Domain, opts MigrateOptions) error {
	found, exists, err := c.owned(d)
	if err != nil {
		return err
	}

	if !exists {
		return ErrDomainNotRunning
	}

	params := []libvirt.TypedParam{
		{Field: libvirt.MigrateParamURI, Value: *libvirt.NewTypedParamValueString(opts.MigrationURI)},
	}

	if opts.BandwidthMiBPerSecond != 0 {
		params = append(params, libvirt.TypedParam{
			Field: libvirt.MigrateParamBandwidth,
			Value: *libvirt.NewTypedParamValueUllong(opts.BandwidthMiBPerSecond),
		})
	}

	flags := libvirt.MigrateLive | libvirt.MigratePeer2peer | libvirt.MigrateAutoConverge | libvirt.MigrateAbortOnError
	if opts.AllowUnsafe {
		flags |= libvirt.MigrateUnsafe
	}

	if opts.MaxDowntimeMs != 0 {
		if err = c.rpc.DomainMigrateSetMaxDowntime(found, opts.MaxDowntimeMs, 0); err != nil {
			return fmt.Errorf("error setting the maximum downtime of domain %q: %w", d.Name, err)
		}
	}

	if _, err = c.rpc.DomainMigratePerform3Params(found, libvirt.OptString{opts.DestinationURI}, params, nil, flags); err != nil {
		return fmt.Errorf("error migrating domain %q: %w", d.Name, err)
	}

	return nil
}

// AbortMigration aborts the job running on a claimed domain: Migrate then fails, and the domain stays here.
//
// It returns ErrDomainNotRunning when this host has no such domain, and ErrNoMigration when it has no job.
func (c *client) AbortMigration(d Domain) error {
	found, exists, err := c.owned(d)
	if err != nil {
		return err
	}

	if !exists {
		return ErrDomainNotRunning
	}

	if err = c.rpc.DomainAbortJob(found); err != nil {
		if hasCode(err, libvirt.ErrOperationInvalid) {
			return ErrNoMigration
		}

		return fmt.Errorf("error aborting the migration of domain %q: %w", d.Name, err)
	}

	return nil
}

// Adoptable reports whether a domain this host has no claim on is the one it would start from
// renderedXML: same name and UUID, transient, with the definition digest Start records.
func (c *client) Adoptable(d Domain, renderedXML string) (bool, error) {
	if err := validateDomain(d); err != nil {
		return false, err
	}

	_, desired, err := domainDefinition(d, renderedXML)
	if err != nil {
		return false, err
	}

	found, exists, err := c.lookup(d)
	if err != nil || !exists {
		return false, err
	}

	current, err := c.definitionMetadata(found)
	if err != nil {
		return false, err
	}

	persistent, err := c.rpc.DomainIsPersistent(found)
	if err != nil {
		return false, err
	}

	return persistent == 0 && current.Full == desired.Full, nil
}
