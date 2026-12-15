// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisord

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/cosi-project/runtime/pkg/state"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/resources/storage"
)

const retiredTimeFormat = "20060102T150405Z"

type retiredVolume struct {
	pool, name, directory string
}

// retiredVolumes checks the volumes to retire and finds the directory of their pools.
func (s *Service) retiredVolumes(ctx context.Context, name string, volumes []*machine.VirtualMachineVolume) ([]retiredVolume, error) {
	retired := make([]retiredVolume, 0, len(volumes))

	for _, volume := range volumes {
		file := volume.GetName()

		prefix := name + "__"

		if file != filepath.Base(file) || strings.ContainsRune(file, 0) || !strings.HasPrefix(file, prefix) || file == prefix {
			return nil, status.Errorf(codes.InvalidArgument, "volume %q is not a plain file name starting with %q", file, prefix)
		}

		pool, err := safe.StateGetByID[*storage.StoragePoolStatus](ctx, s.power, volume.GetPool())
		if state.IsNotFoundError(err) {
			return nil, status.Errorf(codes.InvalidArgument, "this host has no storage pool %q", volume.GetPool())
		}

		if err != nil {
			return nil, status.Errorf(codes.Internal, "error reading storage pool %q: %v", volume.GetPool(), err)
		}

		if pool.TypedSpec().TargetPath == "" {
			return nil, status.Errorf(codes.FailedPrecondition, "storage pool %q has no directory yet", volume.GetPool())
		}

		retired = append(retired, retiredVolume{pool: volume.GetPool(), name: file, directory: pool.TypedSpec().TargetPath})
	}

	return retired, nil
}

// retire renames the volumes to the name followed by the time, without ever overwriting a file, and skips the
// ones which are not there.
func (s *Service) retire(volumes []retiredVolume) ([]*machine.VirtualMachineRetiredVolume, error) {
	suffix := ".retired-" + s.clock.Now().UTC().Format(retiredTimeFormat)
	directories := map[string]struct{}{}

	var renamed []*machine.VirtualMachineRetiredVolume

	for _, volume := range volumes {
		retiredName := volume.name + suffix

		err := renameNoReplace(filepath.Join(volume.directory, volume.name), filepath.Join(volume.directory, retiredName))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}

		if err != nil {
			return renamed, status.Errorf(codes.Internal, "error retiring volume %q of storage pool %q: %v", volume.name, volume.pool, err)
		}

		directories[volume.directory] = struct{}{}

		renamed = append(renamed, &machine.VirtualMachineRetiredVolume{Pool: volume.pool, Name: volume.name, RetiredName: retiredName})
	}

	for directory := range directories {
		if err := syncDirectory(directory); err != nil {
			return renamed, status.Errorf(codes.Internal, "error syncing %s: %v", directory, err)
		}
	}

	return renamed, nil
}

// renameNoReplace renames a file without ever replacing another one. NFS has no such rename: there the new
// name is linked first, which fails when it exists, and the old one removed.
func renameNoReplace(from, to string) error {
	err := unix.Renameat2(unix.AT_FDCWD, from, unix.AT_FDCWD, to, unix.RENAME_NOREPLACE)
	if !errors.Is(err, unix.EINVAL) && !errors.Is(err, unix.ENOSYS) && !errors.Is(err, unix.EOPNOTSUPP) {
		return err
	}

	if err = os.Link(from, to); err != nil {
		return err
	}

	return os.Remove(from)
}

func syncDirectory(directory string) error {
	handle, err := os.Open(directory)
	if err != nil {
		return err
	}

	return errors.Join(handle.Sync(), handle.Close())
}
