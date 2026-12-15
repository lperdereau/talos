// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisord_test

import (
	"context"
	"errors"
	"io"
	"net/netip"
	"testing"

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
)

// readyStopped is a stopped virtual machine whose definition is rendered, with no domain.
func readyStopped(t *testing.T) state.State {
	t.Helper()

	return readyStoppedWith(t, "")
}

// readyStoppedWith is readyStopped, driven by an override of the operator.
func readyStoppedWith(t *testing.T, power string) state.State {
	t.Helper()

	st := setup(t)
	declared := "stopped"

	if power != "" {
		declared = "running"
	}

	addVM(t, st, false, declared)

	if power != "" {
		setOverride(t, st, power)
	}

	spec, err := safe.StateGetByID[*hypervisor.VirtualMachineSpec](t.Context(), st, "vm1")
	require.NoError(t, err)

	override, err := safe.StateGetByID[*hypervisor.VirtualMachinePowerOverride](t.Context(), st, "vm1")
	if !state.IsNotFoundError(err) {
		require.NoError(t, err)
	}

	generation := hypervisor.VirtualMachineEffectiveGeneration(spec, override)

	domainSpec, err := safe.StateUpdateWithConflicts(t.Context(), st, hypervisor.NewVirtualMachineDomainSpec(hypervisor.NamespaceName, "vm1").Metadata(),
		func(res *hypervisor.VirtualMachineDomainSpec) error {
			res.TypedSpec().PowerState = hypervisorhelpers.PowerStateStopped.String()
			res.TypedSpec().DomainXML = "<domain>stopped</domain>"
			res.TypedSpec().ObservedGeneration = generation

			return nil
		})
	require.NoError(t, err)

	vmStatus := hypervisor.NewVirtualMachineStatus(hypervisor.NamespaceName, "vm1")
	vmStatus.TypedSpec().ObservedGeneration = hypervisor.VirtualMachineStatusGeneration(generation, domainSpec)
	vmStatus.TypedSpec().Stage = hypervisorhelpers.VirtualMachineStageReady
	vmStatus.TypedSpec().PowerState = hypervisorhelpers.VirtualMachinePowerStateStopped
	require.NoError(t, st.Create(t.Context(), vmStatus))

	return &handedOverState{State: st}
}

func offlineRequest(t *testing.T) *machine.VirtualMachineMigrateRequest {
	t.Helper()

	request := migrateTo(t, "vm1")
	request.Offline = true
	request.DestinationDomainXml = "<domain/>"
	request.CopyDiskPaths = []string{"/var/mnt/local/vm1__root.raw"}
	request.Copies = []*machine.VirtualMachineDiskCopy{{
		Source:      &machine.VirtualMachineVolume{Pool: "local", Name: "vm1__root.raw"},
		Destination: &machine.VirtualMachineVolume{Pool: "fast", Name: "vm1__root.raw"},
	}}

	return request
}

var offlineCopies = []migrated.Copy{{SourcePool: "local", SourceVolume: "vm1__root.raw", DestinationPool: "fast", DestinationVolume: "vm1__root.raw"}}

func TestMigrateOfflineCreatesThePausedDomainAndMigratesIt(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	clock := clockwork.NewFakeClockAt(migratedAt)
	st := readyStopped(t)

	libvirt := &migrationClient{}

	var (
		createdBefore bool
		override      string
	)

	// libvirt migrates the domain which was created: it is gone from this host once the call returns
	libvirt.during = func(domain.MigrateOptions) error {
		libvirt.mu.Lock()
		defer libvirt.mu.Unlock()

		createdBefore = len(libvirt.created) == 1
		override = overridePower(t, st, "vm1")
		libvirt.domains = nil

		return nil
	}

	c := migrateClient(t, st, libvirt, libvirt, hypervisord.WithMigratedDirectory(dir), hypervisord.WithMigrationClock(clock))

	require.NoError(t, migrate(t.Context(), c, offlineRequest(t)))

	require.True(t, createdBefore, "the domain exists when libvirt is asked to migrate it")
	require.Equal(t, hypervisorhelpers.PowerStateMigrated.String(), override, "the controller leaves the domain alone")
	require.Equal(t, "<domain>stopped</domain>", libvirt.createdXML, "from the definition rendered here")
	require.Equal(t, "vm1", libvirt.created[0].Name)
	require.NotZero(t, libvirt.created[0].UUID)
	require.Equal(t, libvirt.created[0], libvirt.identity, "the domain which is migrated is the one which was created")
	require.True(t, libvirt.options.Offline)
	require.Equal(t, []string{"/var/mnt/local/vm1__root.raw"}, libvirt.options.CopyPaths)
	require.Empty(t, libvirt.removed, "nothing is destroyed once the domain left")

	marker, found := readMarker(t, dir)
	require.True(t, found)
	require.Equal(t, migrated.Marker{Peer: netip.MustParseAddr("192.0.2.2"), At: migratedAt, Copies: offlineCopies}, marker)

	spec := awaitPhase(t, st, hypervisorhelpers.VirtualMachineMigrationPhaseCompleted)
	require.True(t, spec.Offline)
	require.Equal(t, []hypervisor.VirtualMachineMigrationCopySpec{
		{SourcePool: "local", SourceVolume: "vm1__root.raw", DestinationPool: "fast", DestinationVolume: "vm1__root.raw"},
	}, spec.Copies)
}

func TestMigrateOfflineFailureDestroysThePausedDomainAndPutsTheOverrideBack(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	st := readyStopped(t)
	libvirt := &migrationClient{err: errors.New("destination refused")}

	c := migrateClient(t, st, libvirt, libvirt, hypervisord.WithMigratedDirectory(dir))

	err := migrate(t.Context(), c, offlineRequest(t))
	require.Equal(t, codes.Aborted, status.Code(err), err)

	require.Len(t, libvirt.created, 1)
	require.Equal(t, libvirt.created, libvirt.removed, "the guest never ran, so the domain goes")
	require.Empty(t, overridePower(t, st, "vm1"), "the override is back")

	_, found := readMarker(t, dir)
	require.False(t, found)
}

func TestMigrateOfflineFailureKeepsThePreviousOverride(t *testing.T) {
	t.Parallel()

	st := readyStoppedWith(t, "stopped")

	libvirt := &migrationClient{err: errors.New("destination refused")}
	c := migrateClient(t, st, libvirt, libvirt)

	require.Equal(t, codes.Aborted, status.Code(migrate(t.Context(), c, offlineRequest(t))))
	require.Equal(t, "stopped", overridePower(t, st, "vm1"))
	require.NotEmpty(t, libvirt.removed)
}

func TestMigrateOfflineFailureWhichLeavesTheDomainBehindKeepsTheMigratedOverride(t *testing.T) {
	t.Parallel()

	st := readyStopped(t)
	libvirt := &migrationClient{err: errors.New("destination refused"), removeErr: errors.New("daemon down")}
	c := migrateClient(t, st, libvirt, libvirt)

	err := migrate(t.Context(), c, offlineRequest(t))
	require.Equal(t, codes.Aborted, status.Code(err), err)
	require.ErrorContains(t, err, "daemon down")
	require.Equal(t, hypervisorhelpers.PowerStateMigrated.String(), overridePower(t, st, "vm1"), "a domain which stays is not given back to the controller")
}

func TestMigrateOfflineFailureWhichLostTheDomainMarksIt(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	st := readyStopped(t)
	libvirt := &migrationClient{err: errors.New("connection lost")}

	libvirt.during = func(domain.MigrateOptions) error {
		libvirt.mu.Lock()
		defer libvirt.mu.Unlock()

		libvirt.domains = nil

		return nil
	}

	c := migrateClient(t, st, libvirt, libvirt, hypervisord.WithMigratedDirectory(dir))

	require.Equal(t, codes.Unknown, status.Code(migrate(t.Context(), c, offlineRequest(t))))
	require.Empty(t, libvirt.removed)

	marker, found := readMarker(t, dir)
	require.True(t, found)
	require.Equal(t, offlineCopies, marker.Copies)
	require.Equal(t, hypervisorhelpers.PowerStateMigrated.String(), overridePower(t, st, "vm1"))
}

func TestMigrateOfflineCreationFailureGivesTheVirtualMachineBack(t *testing.T) {
	t.Parallel()

	st := readyStopped(t)
	libvirt := &migrationClient{createErr: errors.New("QEMU did not start")}
	c := migrateClient(t, st, libvirt, libvirt)

	err := migrate(t.Context(), c, offlineRequest(t))
	require.Equal(t, codes.Aborted, status.Code(err), err)
	require.ErrorContains(t, err, "QEMU did not start")
	require.Zero(t, libvirt.calls, "libvirt was not asked to migrate")
	require.Empty(t, overridePower(t, st, "vm1"))
}

func TestMigrateOfflineRefuses(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		st      func(*testing.T) state.State
		domains []domain.Domain
		code    codes.Code
		message string
	}{
		"a virtual machine which runs": {st: readyToMigrate, code: codes.FailedPrecondition, message: "not driven towards stopped"},
		"a domain which is there":      {st: readyStopped, domains: []domain.Domain{{Name: "vm1"}}, code: codes.FailedPrecondition, message: "has a domain on this host"},
		"a virtual machine not declared": {
			st:      func(t *testing.T) state.State { return &handedOverState{State: setup(t)} },
			code:    codes.NotFound,
			message: "not managed",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			st := test.st(t)
			libvirt := &migrationClient{domains: test.domains}
			c := migrateClient(t, st, libvirt, libvirt)

			err := migrate(t.Context(), c, offlineRequest(t))
			require.Equal(t, test.code, status.Code(err), err)
			require.ErrorContains(t, err, test.message)
			require.Empty(t, libvirt.created)
			require.Zero(t, libvirt.calls)
			require.Empty(t, overridePower(t, st, "vm1"), "nothing was written")
		})
	}
}

func TestMigrateRefusesACopyWithoutVolumes(t *testing.T) {
	t.Parallel()

	libvirt := &migrationClient{}
	c := migrateClient(t, readyStopped(t), libvirt, libvirt)

	request := offlineRequest(t)
	request.Copies[0].Destination.Name = ""

	require.Equal(t, codes.InvalidArgument, status.Code(migrate(t.Context(), c, request)))
}

// The copies a completed live migration made are kept with the mark and published with the status.
func TestMigrateKeepsTheCopiesOfALiveMigration(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	st := readyToMigrate(t)
	c := migrateClient(t, st, &migrationClient{}, &migrationClient{}, hypervisord.WithMigratedDirectory(dir), hypervisord.WithMigrationClock(clockwork.NewFakeClockAt(migratedAt)))

	request := offlineRequest(t)
	request.Offline = false

	require.NoError(t, migrate(t.Context(), c, request))

	marker, found := readMarker(t, dir)
	require.True(t, found)
	require.Equal(t, offlineCopies, marker.Copies)

	spec := awaitPhase(t, st, hypervisorhelpers.VirtualMachineMigrationPhaseCompleted)
	require.False(t, spec.Offline)
	require.Len(t, spec.Copies, 1)
}

// A reboot drops the status with the override: the host which wrote the override again publishes the copies its mark holds.
func TestRunPublishesTheCopiesOfTheMarkWithTheOverride(t *testing.T) {
	t.Parallel()

	st := setup(t)
	dir := t.TempDir()

	declareNamed(t, st, "vm1")
	require.NoError(t, migrated.Write(dir, "vm1", migrated.Marker{Peer: netip.MustParseAddr("192.0.2.2"), At: migratedAt, Copies: offlineCopies}))

	service := hypervisord.NewService(st, zap.NewNop(),
		func(context.Context, domain.Domain) (io.ReadWriteCloser, error) {
			return nil, errors.New("no console in this test")
		},
		hypervisord.WithPowerState(st), hypervisord.WithMigratedDirectory(dir))

	go service.Run(t.Context())

	spec := awaitStatus(t, st, func(migrationSpec) bool { return true })
	require.Equal(t, hypervisorhelpers.VirtualMachineMigrationRoleSource, spec.Role)
	require.Equal(t, hypervisorhelpers.VirtualMachineMigrationPhaseCompleted, spec.Phase)
	require.Equal(t, "192.0.2.2", spec.Peer.String())
	require.Equal(t, []hypervisor.VirtualMachineMigrationCopySpec{
		{SourcePool: "local", SourceVolume: "vm1__root.raw", DestinationPool: "fast", DestinationVolume: "vm1__root.raw"},
	}, spec.Copies)
	require.Equal(t, hypervisorhelpers.PowerStateMigrated.String(), overridePowerOf(t, st, "vm1"))
}
