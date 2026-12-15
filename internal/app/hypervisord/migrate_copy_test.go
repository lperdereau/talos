// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisord_test

import (
	"context"
	"errors"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/cosi-project/runtime/pkg/state"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/siderolabs/talos/internal/app/hypervisord"
	"github.com/siderolabs/talos/internal/pkg/libvirt/domain"
	"github.com/siderolabs/talos/internal/pkg/libvirt/migrated"
	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
	"github.com/siderolabs/talos/pkg/machinery/resources/storage"
)

var migratedAt = time.Date(2026, 12, 15, 10, 15, 0, 0, time.UTC)

func TestMigrateCarriesTheDisksToCopy(t *testing.T) {
	t.Parallel()

	st := readyToMigrate(t)
	migrations := &migrationClient{}
	base := shortTempDir(t)
	c := migrateClient(t, st, migrations, &migrationClient{}, hypervisord.WithMigrationDirectory(base))

	request := migrateTo(t, "vm1")
	request.DestinationDomainXml = "<domain/>"
	request.CopyDiskPaths = []string{"/var/mnt/pool1/vm1__root.raw"}

	require.NoError(t, migrate(t.Context(), c, request))

	require.Equal(t, domain.MigrateOptions{
		DestinationURI: "qemu+unix:///system?socket=" + base + "/vm1/driver.sock",
		MigrationURI:   "unix://" + base + "/vm1/qemu.sock",
		DisksURI:       "unix://" + base + "/vm1/nbd.sock",
		DestinationXML: "<domain/>",
		CopyPaths:      []string{"/var/mnt/pool1/vm1__root.raw"},
	}, migrations.options)
}

func readMarker(t *testing.T, dir string) (migrated.Marker, bool) {
	t.Helper()

	marker, found, err := migrated.Read(dir, "vm1")
	require.NoError(t, err)

	return marker, found
}

func TestMigrateMarksTheVirtualMachineWhichLeft(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		migrations *migrationClient
		domains    *migrationClient
		marked     bool
		code       codes.Code
	}{
		"completed":                      {migrations: &migrationClient{}, domains: &migrationClient{}, marked: true},
		"failed, and the domain is gone": {migrations: &migrationClient{err: errors.New("connection lost")}, domains: &migrationClient{}, marked: true, code: codes.Unknown},
		"failed, and the guest stayed": {
			migrations: &migrationClient{err: errors.New("destination refused")},
			domains:    &migrationClient{domains: []domain.Domain{{Name: "vm1"}}},
			code:       codes.Aborted,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			clock := clockwork.NewFakeClockAt(migratedAt)
			c := migrateClient(t, readyToMigrate(t), test.migrations, test.domains, hypervisord.WithMigratedDirectory(dir), hypervisord.WithMigrationClock(clock))

			require.Equal(t, test.code, status.Code(migrate(t.Context(), c, migrateTo(t, "vm1"))))

			marker, found := readMarker(t, dir)
			require.Equal(t, test.marked, found)

			if test.marked {
				require.Equal(t, migrated.Marker{Peer: netip.MustParseAddr("192.0.2.2"), At: migratedAt}, marker)
			}
		})
	}
}

func writeMarker(t *testing.T, dir string) {
	t.Helper()

	require.NoError(t, migrated.Write(dir, "vm1", migrated.Marker{Peer: netip.MustParseAddr("192.0.2.2"), At: migratedAt}))
}

func TestTheMarkOfAMigrationIsRemovedWhenTheVirtualMachineComesBack(t *testing.T) {
	t.Parallel()

	t.Run("MigrateEnd, once the virtual machine is not declared", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		st := setup(t)
		addVM(t, st, false, "running")
		writeMarker(t, dir)

		c := powerClient(t, st, nil, hypervisord.WithMigratedDirectory(dir))

		_, err := c.MigrateEnd(t.Context(), &machine.VirtualMachineMigrateEndRequest{Name: "vm1"})
		require.NoError(t, err)

		_, found := readMarker(t, dir)
		require.True(t, found, "the virtual machine is still declared here")

		require.NoError(t, st.Destroy(t.Context(), hypervisor.NewVirtualMachineSpec(hypervisor.NamespaceName, "vm1").Metadata()))

		_, err = c.MigrateEnd(t.Context(), &machine.VirtualMachineMigrateEndRequest{Name: "vm1"})
		require.NoError(t, err)

		_, found = readMarker(t, dir)
		require.False(t, found)
	})

	t.Run("MigrateIncoming", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		writeMarker(t, dir)

		c := powerClient(t, setup(t), nil, hypervisord.WithMigrationConnector(nil, newFakeDaemon(t).dial), hypervisord.WithMigratedDirectory(dir))

		openIncoming(t, c, "192.0.2.1")

		_, found := readMarker(t, dir)
		require.False(t, found)
	})

	t.Run("Start", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		st := setup(t)
		addVM(t, st, false, "running")
		setOverride(t, st, hypervisorhelpers.PowerStateMigrated.String())
		writeMarker(t, dir)

		c := powerClient(t, st, nil, hypervisord.WithMigratedDirectory(dir))

		_, err := c.Start(t.Context(), &machine.VirtualMachineStartRequest{Name: "vm1"})
		require.NoError(t, err)
		require.Empty(t, overridePower(t, st, "vm1"))

		_, found := readMarker(t, dir)
		require.False(t, found)
	})
}

func declareNamed(t *testing.T, st state.State, name string) {
	t.Helper()

	vm := hypervisor.NewVirtualMachineSpec(hypervisor.NamespaceName, name)
	vm.TypedSpec().PowerState = "running"
	require.NoError(t, st.Create(t.Context(), vm))
}

func markNamed(t *testing.T, dir, name string) {
	t.Helper()

	require.NoError(t, migrated.Write(dir, name, migrated.Marker{Peer: netip.MustParseAddr("192.0.2.2"), At: migratedAt}))
}

func awaitOverride(t *testing.T, st state.State, name string) string {
	t.Helper()

	res, err := st.WatchFor(t.Context(), hypervisor.NewVirtualMachinePowerOverride(hypervisor.NamespaceName, name).Metadata(), state.WithEventTypes(state.Created, state.Updated))
	require.NoError(t, err)

	override, ok := res.(*hypervisor.VirtualMachinePowerOverride)
	require.True(t, ok)

	return override.TypedSpec().PowerState
}

// A reboot drops the migrated override: the service writes it again for a virtual machine which was migrated and which it declares.
func TestRunWritesTheMigratedOverrideAgain(t *testing.T) {
	t.Parallel()

	st := setup(t)
	dir := t.TempDir()

	// declared and marked, declared and marked with an override of the operator, and declared with no mark
	for _, name := range []string{"marked", "overridden", "unmarked"} {
		declareNamed(t, st, name)
	}

	markNamed(t, dir, "marked")
	markNamed(t, dir, "overridden")

	override := hypervisor.NewVirtualMachinePowerOverride(hypervisor.NamespaceName, "overridden")
	override.TypedSpec().PowerState = "stopped"
	require.NoError(t, st.Create(t.Context(), override))

	service := hypervisord.NewService(st, zap.NewNop(),
		func(context.Context, domain.Domain) (io.ReadWriteCloser, error) {
			return nil, errors.New("no console in this test")
		},
		hypervisord.WithPowerState(st), hypervisord.WithMigratedDirectory(dir))

	go service.Run(t.Context())

	require.Equal(t, hypervisorhelpers.PowerStateMigrated.String(), awaitOverride(t, st, "marked"))

	// events are handled in order: once a virtual machine declared later is restored, the earlier ones have been looked at
	for _, name := range []string{"overridden", "unmarked"} {
		_, err := safe.StateUpdateWithConflicts(t.Context(), st, hypervisor.NewVirtualMachineSpec(hypervisor.NamespaceName, name).Metadata(),
			func(res *hypervisor.VirtualMachineSpec) error { return nil })
		require.NoError(t, err)
	}

	markNamed(t, dir, "late")
	declareNamed(t, st, "late")

	require.Equal(t, hypervisorhelpers.PowerStateMigrated.String(), awaitOverride(t, st, "late"))

	// at boot the spec may exist before /var, where the marks are, is mounted: the domain spec comes once it is
	declareNamed(t, st, "boot")
	markNamed(t, dir, "boot")
	require.NoError(t, st.Create(t.Context(), hypervisor.NewVirtualMachineDomainSpec(hypervisor.NamespaceName, "boot")))

	require.Equal(t, hypervisorhelpers.PowerStateMigrated.String(), awaitOverride(t, st, "boot"))

	require.Equal(t, "stopped", overridePowerOf(t, st, "overridden"), "an override is not replaced")
	require.Empty(t, overridePowerOf(t, st, "unmarked"))
}

func overridePowerOf(t *testing.T, st state.State, name string) string {
	t.Helper()

	override, err := st.Get(t.Context(), hypervisor.NewVirtualMachinePowerOverride(hypervisor.NamespaceName, name).Metadata())
	if state.IsNotFoundError(err) {
		return ""
	}

	require.NoError(t, err)

	typed, ok := override.(*hypervisor.VirtualMachinePowerOverride)
	require.True(t, ok)

	return typed.TypedSpec().PowerState
}

func TestMigrateStatusOnTheSourceComputesTheDiskRate(t *testing.T) {
	t.Parallel()

	clock := clockwork.NewFakeClock()
	st := readyToMigrate(t)
	run := startBlocked(t, st, clock, migrateTo(t, "vm1"), nil)

	copying := func(processed uint64) domain.JobStats {
		return domain.JobStats{Type: domain.JobRunning, Disk: domain.DataStats{Total: 1 << 30, Processed: processed, BytesPerSecond: 7}}
	}

	for _, step := range []struct {
		processed uint64
		elapsed   time.Duration
		rate      uint64
	}{
		{processed: 100 << 20, elapsed: time.Second, rate: 100 << 20},
		{processed: 400 << 20, elapsed: 2 * time.Second, rate: 300 << 20},
		{processed: 400 << 20, elapsed: 3 * time.Second, rate: 0},
	} {
		run.migrations.setJob(copying(step.processed))
		tick(t, clock, time.Second)

		spec := awaitStatus(t, st, func(spec migrationSpec) bool { return spec.Elapsed == step.elapsed })
		require.Equal(t, step.processed, spec.Disks.Processed)
		require.Equal(t, step.rate, spec.Disks.BytesPerSecond, "the change since the previous poll, not what libvirt reports")
	}

	run.migrations.unblock(nil)
	require.NoError(t, <-run.done)
}

func addPool(t *testing.T, st state.State, directory string) {
	t.Helper()

	pool := storage.NewStoragePoolStatus(storage.NamespaceName, "pool1")
	pool.TypedSpec().TargetPath = directory
	pool.TypedSpec().Phase = storage.StoragePoolPhaseReady
	require.NoError(t, st.Create(t.Context(), pool))
}

func writeVolume(t *testing.T, directory, name, content string) {
	t.Helper()

	require.NoError(t, os.WriteFile(filepath.Join(directory, name), []byte(content), 0o600))
}

func retireClient(t *testing.T, st state.State) machine.HypervisorServiceClient {
	t.Helper()

	return powerClient(t, st, nil, hypervisord.WithMigrationClock(clockwork.NewFakeClockAt(migratedAt)))
}

func TestMigrateEndRetiresTheVolumesByRenamingThem(t *testing.T) {
	t.Parallel()

	st := setup(t)
	pool := t.TempDir()
	addPool(t, st, pool)

	writeVolume(t, pool, "vm1__root.raw", "root")
	writeVolume(t, pool, "vm1__data.qcow2", "data")
	writeVolume(t, pool, "vm2__root.raw", "another virtual machine")

	response, err := retireClient(t, st).MigrateEnd(t.Context(), &machine.VirtualMachineMigrateEndRequest{
		Name: "vm1",
		RetiredVolumes: []*machine.VirtualMachineVolume{
			{Pool: "pool1", Name: "vm1__root.raw"},
			{Pool: "pool1", Name: "vm1__missing.raw"},
			{Pool: "pool1", Name: "vm1__data.qcow2"},
		},
	})
	require.NoError(t, err)

	require.Len(t, response.GetRetired(), 2, "a volume which is not there is skipped")
	require.Equal(t, "vm1__root.raw", response.GetRetired()[0].GetName())
	require.Equal(t, "pool1", response.GetRetired()[0].GetPool())
	require.Equal(t, "vm1__root.raw.retired-20261215T101500Z", response.GetRetired()[0].GetRetiredName())
	require.Equal(t, "vm1__data.qcow2.retired-20261215T101500Z", response.GetRetired()[1].GetRetiredName())

	require.NoFileExists(t, filepath.Join(pool, "vm1__root.raw"))
	require.FileExists(t, filepath.Join(pool, "vm2__root.raw"))

	content, err := os.ReadFile(filepath.Join(pool, "vm1__root.raw.retired-20261215T101500Z"))
	require.NoError(t, err)
	require.Equal(t, "root", string(content), "the volume is renamed, not copied")
}

func TestMigrateEndNeverOverwritesARetiredVolume(t *testing.T) {
	t.Parallel()

	st := setup(t)
	pool := t.TempDir()
	addPool(t, st, pool)

	writeVolume(t, pool, "vm1__root.raw", "new")
	writeVolume(t, pool, "vm1__root.raw.retired-20261215T101500Z", "old")

	_, err := retireClient(t, st).MigrateEnd(t.Context(), &machine.VirtualMachineMigrateEndRequest{
		Name:           "vm1",
		RetiredVolumes: []*machine.VirtualMachineVolume{{Pool: "pool1", Name: "vm1__root.raw"}},
	})
	require.Equal(t, codes.Internal, status.Code(err), err)

	for name, want := range map[string]string{"vm1__root.raw": "new", "vm1__root.raw.retired-20261215T101500Z": "old"} {
		content, readErr := os.ReadFile(filepath.Join(pool, name))
		require.NoError(t, readErr)
		require.Equal(t, want, string(content))
	}
}

func TestMigrateEndRefusesWhatItCannotRetire(t *testing.T) {
	t.Parallel()

	st := setup(t)
	pool := t.TempDir()
	addPool(t, st, pool)
	writeVolume(t, pool, "vm1__root.raw", "root")

	declared := setup(t)
	addVM(t, declared, false, "running")
	addPool(t, declared, pool)

	for name, test := range map[string]struct {
		client machine.HypervisorServiceClient
		volume *machine.VirtualMachineVolume
		code   codes.Code
	}{
		"a path":                  {client: retireClient(t, st), volume: &machine.VirtualMachineVolume{Pool: "pool1", Name: "../vm1__root.raw"}, code: codes.InvalidArgument},
		"a directory":             {client: retireClient(t, st), volume: &machine.VirtualMachineVolume{Pool: "pool1", Name: "dir/vm1__root.raw"}, code: codes.InvalidArgument},
		"another virtual machine": {client: retireClient(t, st), volume: &machine.VirtualMachineVolume{Pool: "pool1", Name: "vm2__root.raw"}, code: codes.InvalidArgument},
		"the prefix alone":        {client: retireClient(t, st), volume: &machine.VirtualMachineVolume{Pool: "pool1", Name: "vm1__"}, code: codes.InvalidArgument},
		"no prefix":               {client: retireClient(t, st), volume: &machine.VirtualMachineVolume{Pool: "pool1", Name: "root.raw"}, code: codes.InvalidArgument},
		"a pool this host lacks":  {client: retireClient(t, st), volume: &machine.VirtualMachineVolume{Pool: "pool2", Name: "vm1__root.raw"}, code: codes.InvalidArgument},
		"a declared virtual machine": {
			client: retireClient(t, declared),
			volume: &machine.VirtualMachineVolume{Pool: "pool1", Name: "vm1__root.raw"},
			code:   codes.FailedPrecondition,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := test.client.MigrateEnd(t.Context(), &machine.VirtualMachineMigrateEndRequest{
				Name:           "vm1",
				RetiredVolumes: []*machine.VirtualMachineVolume{test.volume},
			})
			require.Equal(t, test.code, status.Code(err), err)
			require.FileExists(t, filepath.Join(pool, "vm1__root.raw"), "nothing was renamed")
		})
	}
}
