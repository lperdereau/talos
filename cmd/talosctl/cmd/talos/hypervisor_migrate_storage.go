// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package talos

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/cosi-project/runtime/pkg/safe"

	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/client"
	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
	"github.com/siderolabs/talos/pkg/machinery/resources/storage"
)

const (
	// readyTimePerGiB is the time the destination is given to provision each GiB of a disk to copy, which it may copy from its image library.
	readyTimePerGiB = 15 * time.Second

	// copyTimePerGiB is the time added to the default --timeout for each GiB of a disk to copy.
	copyTimePerGiB = 165 * time.Second

	bytesPerGiB = 1 << 30
)

// storageMapping says which storage pool each pool of the virtual machine goes to on the destination.
type storageMapping struct {
	// all is the pool every pool goes to, unless pools says otherwise
	all   string
	pools map[string]string
}

func parseTargetStorage(values []string) (storageMapping, error) {
	mapping := storageMapping{pools: map[string]string{}}

	for _, value := range values {
		if value == "" {
			return storageMapping{}, errors.New("--target-storage must not be empty")
		}

		source, destination, mapped := strings.Cut(value, ":")

		switch {
		case !mapped:
			if mapping.all != "" {
				return storageMapping{}, fmt.Errorf("--target-storage %q: every pool is already mapped to %q", value, mapping.all)
			}

			mapping.all = source
		case source == "" || destination == "" || strings.Contains(destination, ":"):
			return storageMapping{}, fmt.Errorf("--target-storage %q: expected a pool, or source-pool:destination-pool", value)
		default:
			if previous, found := mapping.pools[source]; found {
				return storageMapping{}, fmt.Errorf("--target-storage %q: pool %q is already mapped to %q", value, source, previous)
			}

			mapping.pools[source] = destination
		}
	}

	return mapping, nil
}

func (m storageMapping) empty() bool {
	return m.all == "" && len(m.pools) == 0
}

// destination returns the pool a pool of the virtual machine goes to on the destination.
func (m storageMapping) destination(pool string) (string, bool) {
	if destination, found := m.pools[pool]; found {
		return destination, true
	}

	return m.all, m.all != ""
}

// diskCopy is a disk of the virtual machine which is copied to another storage pool of the destination.
type diskCopy struct {
	name                  string
	pool, destinationPool string
	// volume is the name of the file in the pool on the source, and destinationVolume on the destination
	volume, destinationVolume string
	path, destinationPath     string
	size                      uint64
	format                    string
}

func (c diskCopy) String() string {
	return fmt.Sprintf("%s (%s to %s)", c.name, c.pool, c.destinationPool)
}

func volumeName(disk hypervisor.VirtualMachineDiskStatusSpec) string {
	if disk.Volume != "" {
		return disk.Volume
	}

	return filepath.Base(disk.SourcePath)
}

func writable(disk hypervisor.VirtualMachineDiskStatusSpec) bool {
	return !disk.ReadOnly && disk.Pool != ""
}

// plannedCopies lists the disks the mapping sends to another pool, with the path each is to have on the destination.
func plannedCopies(disks []hypervisor.VirtualMachineDiskStatusSpec, mapping storageMapping, targets map[string]string) ([]diskCopy, error) {
	var copies []diskCopy

	for _, disk := range disks {
		destination, mapped := mapping.destination(disk.Pool)
		if !writable(disk) || !mapped {
			continue
		}

		if disk.SourcePath == "" {
			return nil, fmt.Errorf("disk %q is not ready on the source: %s", disk.Name, disk.Error)
		}

		copies = append(copies, diskCopy{
			name:              disk.Name,
			pool:              disk.Pool,
			destinationPool:   destination,
			volume:            volumeName(disk),
			destinationVolume: volumeName(disk),
			path:              disk.SourcePath,
			destinationPath:   filepath.Join(targets[destination], volumeName(disk)),
			size:              disk.Size,
			format:            disk.Format,
		})
	}

	slices.SortFunc(copies, func(a, b diskCopy) int { return strings.Compare(a.name, b.name) })

	return copies, nil
}

func describeCopies(copies []diskCopy) string {
	descriptions := make([]string, 0, len(copies))

	for _, c := range copies {
		descriptions = append(descriptions, c.String())
	}

	return "disks to copy: " + strings.Join(descriptions, ", ")
}

// refuseHeldTargets refuses a copy whose target the destination holds: the destination would adopt that file and the copy would overwrite it.
func refuseHeldTargets(copies []diskCopy, exists func(path string) (bool, error)) error {
	for _, c := range copies {
		held, err := exists(c.destinationPath)
		if err != nil {
			return fmt.Errorf("error looking for %s on the destination: %w", c.destinationPath, err)
		}

		if held {
			return fmt.Errorf("disk %q: the destination already holds %s: choose another pool", c.name, c.destinationPath)
		}
	}

	return nil
}

// provisionedCopies pairs each copy with the disk the destination provisioned for it, which must have the size and the format the source disk has.
func provisionedCopies(copies []diskCopy, destination []hypervisor.VirtualMachineDiskStatusSpec) ([]diskCopy, error) {
	provisioned := make([]diskCopy, 0, len(copies))

	for _, c := range copies {
		index := slices.IndexFunc(destination, func(disk hypervisor.VirtualMachineDiskStatusSpec) bool {
			return disk.Name == c.name && disk.Pool == c.destinationPool && disk.SourcePath != ""
		})
		if index < 0 {
			return nil, fmt.Errorf("disk %q: the destination provisioned no volume in storage pool %q", c.name, c.destinationPool)
		}

		disk := destination[index]

		if disk.Size != c.size || disk.Format != c.format {
			return nil, fmt.Errorf("disk %q is %d bytes in format %q on the source, and %d bytes in format %q on the destination: the copy needs the same",
				c.name, c.size, c.format, disk.Size, disk.Format)
		}

		c.destinationPath, c.destinationVolume = disk.SourcePath, volumeName(disk)
		provisioned = append(provisioned, c)
	}

	return provisioned, nil
}

// sameFile tells whether the destination holds the disk of the source as the very file of the source, where the mapping does not send it to a pool of the same name.
func sameFile(disk hypervisor.VirtualMachineDiskStatusSpec, destination []hypervisor.VirtualMachineDiskStatusSpec, mapping storageMapping) bool {
	mapped, found := mapping.destination(disk.Pool)

	return slices.ContainsFunc(destination, func(other hypervisor.VirtualMachineDiskStatusSpec) bool {
		return other.Name == disk.Name && other.Pool == disk.Pool && other.SourcePath == disk.SourcePath && (!found || mapped != other.Pool)
	})
}

// copiedDisks finds the disks which are not the same file on both nodes, from what both nodes say of them.
//
// A disk is copied when the mapping sends its pool to the pool it has on the destination, or when its path or pool is not the same there.
func copiedDisks(source, destination []hypervisor.VirtualMachineDiskStatusSpec, mapping storageMapping) []diskCopy {
	var copies []diskCopy

	for _, disk := range source {
		if !writable(disk) || disk.SourcePath == "" || sameFile(disk, destination, mapping) {
			continue
		}

		index := slices.IndexFunc(destination, func(other hypervisor.VirtualMachineDiskStatusSpec) bool {
			return other.Name == disk.Name && writable(other) && other.SourcePath != ""
		})
		if index < 0 {
			continue
		}

		other := destination[index]

		copies = append(copies, diskCopy{
			name:              disk.Name,
			pool:              disk.Pool,
			destinationPool:   other.Pool,
			volume:            volumeName(disk),
			destinationVolume: volumeName(other),
			path:              disk.SourcePath,
			destinationPath:   other.SourcePath,
			size:              disk.Size,
			format:            disk.Format,
		})
	}

	return copies
}

// copyTargets finds the volumes the destination holds for the disks which are copied, even those it did not finish provisioning.
// startedCopies returns the copies the source recorded for its migration, whatever its phase, or nil when it recorded none.
func startedCopies(status hypervisor.VirtualMachineMigrationStatusSpec, found bool, disks []hypervisor.VirtualMachineDiskStatusSpec) []diskCopy {
	if !found || status.Role != hypervisorhelpers.VirtualMachineMigrationRoleSource || len(status.Copies) == 0 {
		return nil
	}

	return recordedCopies(status.Copies, disks)
}

// recordedCopies turns the copies a node recorded into disk copies, named and located by the disks it declares.
func recordedCopies(recorded []hypervisor.VirtualMachineMigrationCopySpec, disks []hypervisor.VirtualMachineDiskStatusSpec) []diskCopy {
	copies := make([]diskCopy, 0, len(recorded))

	for _, r := range recorded {
		c := diskCopy{
			name:              r.SourceVolume,
			pool:              r.SourcePool,
			destinationPool:   r.DestinationPool,
			volume:            r.SourceVolume,
			destinationVolume: r.DestinationVolume,
		}

		if index := slices.IndexFunc(disks, func(disk hypervisor.VirtualMachineDiskStatusSpec) bool {
			return disk.Pool == r.SourcePool && volumeName(disk) == r.SourceVolume
		}); index >= 0 {
			c.name, c.path = disks[index].Name, disks[index].SourcePath
		}

		copies = append(copies, c)
	}

	return copies
}

func copyTargets(source, destination []hypervisor.VirtualMachineDiskStatusSpec, mapping storageMapping) []diskCopy {
	var targets []diskCopy

	for _, disk := range source {
		if !writable(disk) || sameFile(disk, destination, mapping) {
			continue
		}

		for _, other := range destination {
			if other.Name == disk.Name && writable(other) && other.Volume != "" && isTarget(disk, other, mapping) {
				targets = append(targets, diskCopy{
					name:              disk.Name,
					pool:              disk.Pool,
					destinationPool:   other.Pool,
					volume:            volumeName(disk),
					destinationVolume: other.Volume,
					path:              disk.SourcePath,
					destinationPath:   other.SourcePath,
				})
			}
		}
	}

	return targets
}

func isTarget(disk, other hypervisor.VirtualMachineDiskStatusSpec, mapping storageMapping) bool {
	mapped, found := mapping.destination(disk.Pool)

	return (found && mapped == other.Pool) || other.Pool != disk.Pool || (other.SourcePath != "" && other.SourcePath != disk.SourcePath)
}

// pathPairs maps each path of the source which is in a pool the mapping moves to the path the destination gives it.
func pathPairs(
	sourceDisks, destinationDisks []hypervisor.VirtualMachineDiskStatusSpec,
	sourceSeed, destinationSeed []hypervisor.CloudInitStatusSpec,
	mapping storageMapping,
) map[string]string {
	pairs := map[string]string{}

	diskPairs(pairs, sourceDisks, destinationDisks, mapping)
	seedPairs(pairs, sourceSeed, destinationSeed, mapping)

	return pairs
}

func diskPairs(pairs map[string]string, source, destination []hypervisor.VirtualMachineDiskStatusSpec, mapping storageMapping) {
	for _, disk := range source {
		pool, mapped := mapping.destination(disk.Pool)
		if !mapped || disk.SourcePath == "" {
			continue
		}

		if index := slices.IndexFunc(destination, func(other hypervisor.VirtualMachineDiskStatusSpec) bool {
			return other.Name == disk.Name && other.Pool == pool && other.SourcePath != ""
		}); index >= 0 {
			pairs[disk.SourcePath] = destination[index].SourcePath
		}
	}
}

func seedPairs(pairs map[string]string, source, destination []hypervisor.CloudInitStatusSpec, mapping storageMapping) {
	for _, seed := range source {
		pool, mapped := mapping.destination(seed.Pool)
		if !mapped || seed.Path == "" {
			continue
		}

		// the name of a seed depends on its pool: the same seed is the one with the same content
		if index := slices.IndexFunc(destination, func(other hypervisor.CloudInitStatusSpec) bool {
			return other.Pool == pool && other.Path != "" && other.Digest == seed.Digest
		}); index >= 0 {
			pairs[filepath.Join(seed.Path, seed.Name)] = filepath.Join(destination[index].Path, destination[index].Name)
		}
	}
}

// definitionDifference compares the definition of the destination with the one of the source, in which the paths of the
// pools which move are replaced by their path on the destination. It returns where they differ, or an empty string.
func definitionDifference(sourceXML, destinationXML string, pairs map[string]string) string {
	replacements := make([]string, 0, 4*len(pairs))

	for _, from := range slices.Sorted(maps.Keys(pairs)) {
		for _, quote := range []string{`"`, `'`} {
			replacements = append(replacements, quote+from+quote, quote+pairs[from]+quote)
		}
	}

	replaced := strings.NewReplacer(replacements...).Replace(sourceXML)

	if replaced == destinationXML {
		return ""
	}

	return firstDifference(replaced, destinationXML)
}

// readyTimeout is how long the destination is given to be ready: its provisioning of the disks to copy takes longer for larger ones.
func readyTimeout(copies []diskCopy) time.Duration {
	return destinationReadyTimeout + time.Duration(copiedGiB(copies))*readyTimePerGiB
}

// copyAllowance is what the default --timeout is extended by for the disks to copy.
func copyAllowance(copies []diskCopy) time.Duration {
	return time.Duration(copiedGiB(copies)) * copyTimePerGiB
}

func copiedGiB(copies []diskCopy) uint64 {
	var total uint64

	for _, c := range copies {
		total += (c.size + bytesPerGiB - 1) / bytesPerGiB
	}

	return total
}

func retiredVolumes(copies []diskCopy, onDestination bool) []*machine.VirtualMachineVolume {
	volumes := make([]*machine.VirtualMachineVolume, 0, len(copies))

	for _, c := range copies {
		if onDestination {
			volumes = append(volumes, &machine.VirtualMachineVolume{Pool: c.destinationPool, Name: c.destinationVolume})
		} else {
			volumes = append(volumes, &machine.VirtualMachineVolume{Pool: c.pool, Name: c.volume})
		}
	}

	return volumes
}

func vmDisks(ctx context.Context, c *client.Client, name string) ([]hypervisor.VirtualMachineDiskStatusSpec, error) {
	statuses, err := safe.StateListAll[*hypervisor.VirtualMachineDiskStatus](ctx, c.State())
	if err != nil {
		return nil, fmt.Errorf("error listing the disks: %w", err)
	}

	var disks []hypervisor.VirtualMachineDiskStatusSpec

	for status := range statuses.All() {
		if status.TypedSpec().VirtualMachine == name {
			disks = append(disks, *status.TypedSpec())
		}
	}

	return disks, nil
}

func vmSeeds(ctx context.Context, c *client.Client, name string) ([]hypervisor.CloudInitStatusSpec, error) {
	statuses, err := safe.StateListAll[*hypervisor.CloudInitStatus](ctx, c.State())
	if err != nil {
		return nil, fmt.Errorf("error listing the cloud-init seeds: %w", err)
	}

	var seeds []hypervisor.CloudInitStatusSpec

	for status := range statuses.All() {
		if status.TypedSpec().VirtualMachine == name {
			seeds = append(seeds, *status.TypedSpec())
		}
	}

	return seeds, nil
}

// destinationPools returns the directory of each of the storage pools of the mapping on the destination, which must be ready.
func destinationPools(ctx context.Context, c *client.Client, mapping storageMapping, sourcePools map[string]struct{}) (map[string]string, error) {
	for source := range mapping.pools {
		if _, used := sourcePools[source]; !used {
			return nil, fmt.Errorf("--target-storage: the virtual machine uses no storage pool %q", source)
		}
	}

	targets := map[string]string{}

	for pool := range sourcePools {
		destination, mapped := mapping.destination(pool)
		if !mapped {
			continue
		}

		status, err := safe.StateGetByID[*storage.StoragePoolStatus](ctx, c.State(), destination)
		if err != nil {
			return nil, fmt.Errorf("error getting storage pool %q on the destination: %w", destination, err)
		}

		if status.TypedSpec().Phase != storage.StoragePoolPhaseReady || status.TypedSpec().TargetPath == "" {
			return nil, fmt.Errorf("storage pool %q is not ready on the destination: %s", destination, status.TypedSpec().Error)
		}

		targets[destination] = status.TypedSpec().TargetPath
	}

	return targets, nil
}

// pathExists tells whether the node holds a file, of any type, at a path.
func pathExists(ctx context.Context, c *client.Client, path string) (bool, error) {
	stream, err := c.LS(ctx, &machine.ListRequest{Root: filepath.Dir(path)})
	if err != nil {
		return false, err
	}

	for {
		info, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return false, nil
		}

		if err != nil {
			return false, err
		}

		if info.GetName() == path {
			if info.GetError() != "" {
				return false, errors.New(info.GetError())
			}

			return true, nil
		}
	}
}
