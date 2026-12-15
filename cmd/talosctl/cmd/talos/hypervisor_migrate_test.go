// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package talos //nolint:testpackage // to test unexported function

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/cosi-project/runtime/pkg/state"
	"github.com/cosi-project/runtime/pkg/state/impl/inmem"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"github.com/siderolabs/talos/pkg/machinery/config/config"
	"github.com/siderolabs/talos/pkg/machinery/config/configpatcher"
	"github.com/siderolabs/talos/pkg/machinery/config/container"
	hypervisorcfg "github.com/siderolabs/talos/pkg/machinery/config/types/hypervisor"
	"github.com/siderolabs/talos/pkg/machinery/config/types/meta"
	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
	"github.com/siderolabs/talos/pkg/machinery/resources/hardware"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
	"github.com/siderolabs/talos/pkg/machinery/resources/network"
	"github.com/siderolabs/talos/pkg/machinery/resources/storage"
)

// machineConfigDeclaring encodes a machine configuration declaring the named virtual machines.
func machineConfigDeclaring(t *testing.T, names ...string) []byte {
	t.Helper()

	documents := make([]config.Document, 0, len(names))

	for _, name := range names {
		documents = append(documents, &hypervisorcfg.VirtualMachineConfigV1Alpha1{
			MetaAPIVersion:   "v1alpha1",
			MetaKind:         hypervisorcfg.VirtualMachineConfigKind,
			MetaName:         name,
			PowerStateConfig: hypervisorhelpers.PowerStateRunning,
			CPUConfig:        hypervisorcfg.VirtualMachineCPU{CPUCount: 1},
			MemoryConfig:     hypervisorcfg.VirtualMachineMemory{MemorySize: meta.MustByteSize("1GiB")},
			FirmwareConfig: hypervisorcfg.VirtualMachineFirmware{
				FirmwareType: hypervisorhelpers.VirtualMachineFirmwareTypeUEFI,
			},
		})
	}

	cfg, err := container.New(documents...)
	require.NoError(t, err)

	body, err := cfg.Bytes()
	require.NoError(t, err)

	return body
}

func TestVirtualMachineDocument(t *testing.T) {
	t.Parallel()

	body := machineConfigDeclaring(t, "first", "second", "third")

	document, err := virtualMachineDocument(body, "second")
	require.NoError(t, err)
	require.Contains(t, string(document), "kind: VirtualMachineConfig")
	require.Contains(t, string(document), "name: second")
	require.NotContains(t, string(document), "first")
	require.NotContains(t, string(document), "third")

	_, err = virtualMachineDocument(body, "missing")
	require.ErrorContains(t, err, `virtual machine "missing" is not declared`)

	_, err = virtualMachineDocument(machineConfigDeclaring(t), "first")
	require.ErrorContains(t, err, "is not declared")
}

func TestDeleteVirtualMachineDocument(t *testing.T) {
	t.Parallel()

	body := machineConfigDeclaring(t, "first", "second", "third")

	patch, err := configpatcher.LoadPatch(deleteVirtualMachineDocument("second"))
	require.NoError(t, err)

	patched, err := configpatcher.Apply(configpatcher.WithBytes(body), []configpatcher.Patch{patch})
	require.NoError(t, err)

	cfg, err := patched.Config()
	require.NoError(t, err)

	names := make([]string, 0, len(cfg.VirtualMachineConfigs()))

	for _, vm := range cfg.VirtualMachineConfigs() {
		names = append(names, vm.Name())
	}

	require.ElementsMatch(t, []string{"first", "third"}, names)
}

func TestDestinationDocument(t *testing.T) {
	t.Parallel()

	const domainUUID = "c737f778-82a1-48dd-990b-67901031bcc5"

	body := machineConfigDeclaring(t, "first")

	document, err := virtualMachineDocument(body, "first")
	require.NoError(t, err)

	destination, declared, err := destinationDocument(document, domainUUID, storageMapping{})
	require.NoError(t, err)
	require.Equal(t, "running", declared, "the power state the source declares")

	var fields map[string]any

	require.NoError(t, yaml.Unmarshal(destination, &fields))
	require.Equal(t, "stopped", fields["powerState"], "whatever the source says")
	require.Equal(t, domainUUID, fields["uuid"])
	require.Equal(t, "first", fields["name"])
	require.Equal(t, "VirtualMachineConfig", fields["kind"])

	_, _, err = destinationDocument(document, "", storageMapping{})
	require.ErrorContains(t, err, "error reading the UUID of the domain on the source")

	_, _, err = destinationDocument(document, "00000000-0000-0000-0000-000000000000", storageMapping{})
	require.ErrorContains(t, err, "nil UUID")
}

func TestSetVirtualMachinePower(t *testing.T) {
	t.Parallel()

	body := machineConfigDeclaring(t, "first", "second")

	patch, err := configpatcher.LoadPatch(setVirtualMachinePower("second", "suspended"))
	require.NoError(t, err)

	patched, err := configpatcher.Apply(configpatcher.WithBytes(body), []configpatcher.Patch{patch})
	require.NoError(t, err)

	cfg, err := patched.Config()
	require.NoError(t, err)

	powers := map[string]string{}

	for _, vm := range cfg.VirtualMachineConfigs() {
		powers[vm.Name()] = vm.PowerState().String()
	}

	require.Equal(t, map[string]string{"first": "running", "second": "suspended"}, powers)
}

func TestMigrateFlagsValidate(t *testing.T) {
	t.Parallel()

	valid := hypervisorMigrateFlags{to: "node-2", timeout: time.Minute}

	for name, test := range map[string]struct {
		change func(*hypervisorMigrateFlags)
		error  string
	}{
		"valid": {change: func(*hypervisorMigrateFlags) {}},
		"all live options": {change: func(f *hypervisorMigrateFlags) {
			f.bwlimit, f.maxDowntime, f.allowUnsafeDiskCache = 100, 250*time.Millisecond, true
		}},
		"timeouts":                    {change: func(f *hypervisorMigrateFlags) { f.progressTimeout, f.completionTimeout = time.Minute, time.Hour }},
		"negative progress timeout":   {change: func(f *hypervisorMigrateFlags) { f.progressTimeout = -time.Second }, error: "must not be negative"},
		"negative completion timeout": {change: func(f *hypervisorMigrateFlags) { f.completionTimeout = -time.Second }, error: "must not be negative"},
		"restart with timeout":        {change: func(f *hypervisorMigrateFlags) { f.restart, f.progressTimeout = true, time.Second }, error: "apply to a live move"},
		"abort with completion timeout": {
			change: func(f *hypervisorMigrateFlags) { f.abort, f.completionTimeout = true, time.Second },
			error:  "--abort cannot be combined with --completion-timeout",
		},
		"restart":                     {change: func(f *hypervisorMigrateFlags) { f.restart = true }},
		"dry run":                     {change: func(f *hypervisorMigrateFlags) { f.dryRun = true }},
		"abort":                       {change: func(f *hypervisorMigrateFlags) { f.abort = true }},
		"no destination":              {change: func(f *hypervisorMigrateFlags) { f.to = "" }, error: "--to is required"},
		"no timeout":                  {change: func(f *hypervisorMigrateFlags) { f.timeout = 0 }, error: "--timeout must be positive"},
		"negative downtime":           {change: func(f *hypervisorMigrateFlags) { f.maxDowntime = -time.Second }, error: "must not be negative"},
		"fractional downtime":         {change: func(f *hypervisorMigrateFlags) { f.maxDowntime = 1500 * time.Microsecond }, error: "whole number of milliseconds"},
		"restart with bwlimit":        {change: func(f *hypervisorMigrateFlags) { f.restart, f.bwlimit = true, 10 }, error: "apply to a live move"},
		"restart with downtime":       {change: func(f *hypervisorMigrateFlags) { f.restart, f.maxDowntime = true, time.Second }, error: "apply to a live move"},
		"abort with restart":          {change: func(f *hypervisorMigrateFlags) { f.abort, f.restart = true, true }, error: "--abort cannot be combined with --restart"},
		"abort with dry run":          {change: func(f *hypervisorMigrateFlags) { f.abort, f.dryRun = true, true }, error: "--abort cannot be combined with --dry-run"},
		"abort with bwlimit":          {change: func(f *hypervisorMigrateFlags) { f.abort, f.bwlimit = true, 1 }, error: "--abort cannot be combined with --bwlimit"},
		"target storage":              {change: func(f *hypervisorMigrateFlags) { f.targetStorage = []string{"pool1:local", "data"} }},
		"bad target storage":          {change: func(f *hypervisorMigrateFlags) { f.targetStorage = []string{"a:b:c"} }, error: "--target-storage"},
		"restart with target storage": {change: func(f *hypervisorMigrateFlags) { f.restart, f.targetStorage = true, []string{"local"} }},
		"restart with target storage and the limits of the copy": {change: func(f *hypervisorMigrateFlags) {
			f.restart, f.targetStorage, f.bwlimit, f.progressTimeout, f.completionTimeout = true, []string{"local"}, 10, time.Second, time.Hour
		}},
		"restart with target storage and downtime": {
			change: func(f *hypervisorMigrateFlags) {
				f.restart, f.targetStorage, f.maxDowntime = true, []string{"local"}, time.Second
			},
			error: "--max-downtime applies to a live move, not to --restart",
		},
		"abort with target storage": {
			change: func(f *hypervisorMigrateFlags) { f.abort, f.targetStorage = true, []string{"local"} },
			error:  "--abort cannot be combined with --target-storage",
		},
		"abort with unsafe": {
			change: func(f *hypervisorMigrateFlags) { f.abort, f.allowUnsafeDiskCache = true, true },
			error:  "--abort cannot be combined with --allow-unsafe-disk-cache",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			flags := valid
			test.change(&flags)

			err := flags.validate()
			if test.error == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, test.error)
		})
	}
}

func TestFirstAddress(t *testing.T) {
	t.Parallel()

	address, err := firstAddress([]netip.Prefix{netip.MustParsePrefix("192.0.2.10/24"), netip.MustParsePrefix("2001:db8::1/64")})
	require.NoError(t, err)
	require.Equal(t, netip.MustParseAddr("192.0.2.10"), address)

	address, err = firstAddress([]netip.Prefix{netip.MustParsePrefix("::ffff:192.0.2.10/120")})
	require.NoError(t, err)
	require.Equal(t, netip.MustParseAddr("192.0.2.10"), address)

	_, err = firstAddress(nil)
	require.ErrorContains(t, err, "no address")
}

func TestDocumentInterfaces(t *testing.T) {
	t.Parallel()

	document, err := virtualMachineDocument([]byte(`apiVersion: v1alpha1
kind: VirtualMachineConfig
name: vm1
networking:
  interfaces:
    - name: net0
      link: br0
    - name: net1
      link: enp1s0
---
apiVersion: v1alpha1
kind: VirtualMachineConfig
name: vm2
`), "vm1")
	require.NoError(t, err)

	interfaces, err := documentInterfaces(document)
	require.NoError(t, err)
	require.Equal(t, []interfaceLink{{Name: "net0", Link: "br0"}, {Name: "net1", Link: "enp1s0"}}, interfaces)

	document, err = virtualMachineDocument([]byte("apiVersion: v1alpha1\nkind: VirtualMachineConfig\nname: vm2\n"), "vm2")
	require.NoError(t, err)

	interfaces, err = documentInterfaces(document)
	require.NoError(t, err)
	require.Empty(t, interfaces)

	_, err = documentInterfaces([]byte("networking: [not, a, map"))
	require.Error(t, err)
}

func newTestState() state.State {
	return state.WrapCore(inmem.NewState())
}

func TestMissingLinks(t *testing.T) {
	t.Parallel()

	st := newTestState()

	for _, name := range []string{"br0", "eth0"} {
		link := network.NewLinkStatus(network.NamespaceName, name)

		if name == "eth0" {
			link.TypedSpec().AltNames = []string{"enp1s0"}
		}

		require.NoError(t, st.Create(t.Context(), link))
	}

	links, err := safe.StateListAll[*network.LinkStatus](t.Context(), st)
	require.NoError(t, err)

	interfaces := []interfaceLink{{Name: "net0", Link: "br0"}, {Name: "net1", Link: "enp1s0"}, {Name: "net2", Link: "br1"}, {Name: "net3", Link: "bond0"}}

	require.Equal(t, []interfaceLink{{Name: "net2", Link: "br1"}, {Name: "net3", Link: "bond0"}}, missingLinks(interfaces, links))
	require.Empty(t, missingLinks(interfaces[:2], links))
	require.Empty(t, missingLinks(nil, links))
}

func TestUsesHostCPU(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		xml  string
		want bool
	}{
		"passthrough": {xml: `<domain type="kvm"><name>vm1</name><cpu mode="host-passthrough" check="none"><topology sockets="1" cores="2" threads="1"/></cpu></domain>`, want: true},
		"host model":  {xml: `<domain type="kvm"><cpu mode="host-model"/></domain>`},
		"custom":      {xml: `<domain type="kvm"><cpu mode="custom" match="exact"><model>Skylake-Server</model></cpu></domain>`},
		"no cpu":      {xml: `<domain type="kvm"><name>vm1</name></domain>`},
		"namespaced": {
			xml:  `<domain type="kvm" xmlns:talos="https://talos.dev/libvirt/domain"><metadata><talos:definition>x</talos:definition></metadata><cpu mode="host-passthrough"/></domain>`,
			want: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got, err := usesHostCPU(test.xml)
			require.NoError(t, err)
			require.Equal(t, test.want, got)
		})
	}

	_, err := usesHostCPU("<domain><cpu")
	require.Error(t, err)

	_, err = usesHostCPU("")
	require.Error(t, err)
}

func TestSameProcessors(t *testing.T) {
	t.Parallel()

	list := func(t *testing.T, models ...string) safe.List[*hardware.Processor] {
		t.Helper()

		st := newTestState()

		for i, model := range models {
			processor := hardware.NewProcessorInfo(string(rune('A' + i)))
			processor.TypedSpec().ProductName = model
			require.NoError(t, st.Create(t.Context(), processor))
		}

		processors, err := safe.StateListAll[*hardware.Processor](t.Context(), st)
		require.NoError(t, err)

		return processors
	}

	epyc, xeon := "AMD EPYC 7543", "Intel(R) Xeon(R) Gold 6338"

	require.Equal(t, []string{epyc, epyc, xeon}, processorModels(list(t, xeon, epyc, epyc)), "sorted, duplicates kept")
	require.Empty(t, processorModels(list(t)))

	require.NoError(t, sameProcessors(processorModels(list(t, epyc, xeon)), processorModels(list(t, xeon, epyc))), "order does not matter")
	require.NoError(t, sameProcessors(nil, nil))

	err := sameProcessors(processorModels(list(t, epyc, epyc)), processorModels(list(t, xeon, xeon)))
	require.ErrorContains(t, err, epyc)
	require.ErrorContains(t, err, xeon)
	require.ErrorContains(t, err, "portable CPU profile")

	require.Error(t, sameProcessors(processorModels(list(t, epyc)), processorModels(list(t, epyc, epyc))), "a socket more is another machine")
	require.Error(t, sameProcessors(processorModels(list(t, epyc)), nil))
}

func TestRenderedFrom(t *testing.T) {
	t.Parallel()

	spec := hypervisor.NewVirtualMachineSpec(hypervisor.NamespaceName, "vm")
	spec.TypedSpec().PowerState = hypervisorhelpers.PowerStateStopped.String()

	override := hypervisor.NewVirtualMachinePowerOverride(hypervisor.NamespaceName, "vm")

	rendered := func(generation string) *hypervisor.VirtualMachineDomainSpec {
		domainSpec := hypervisor.NewVirtualMachineDomainSpec(hypervisor.NamespaceName, "vm")
		domainSpec.TypedSpec().ObservedGeneration = generation

		return domainSpec
	}

	running := hypervisorhelpers.PowerStateRunning.String()

	// the new power state is not in the spec yet
	require.False(t, renderedFrom(rendered(hypervisor.VirtualMachineEffectiveGeneration(spec, nil)), spec, nil, running))

	oldGeneration := hypervisor.VirtualMachineEffectiveGeneration(spec, override)

	spec.TypedSpec().PowerState = running
	spec.Metadata().SetVersion(spec.Metadata().Version().Next())

	// the spec has it, the domain spec has not observed it
	require.False(t, renderedFrom(rendered(oldGeneration), spec, override, running))

	// observed, with the override
	require.True(t, renderedFrom(rendered(hypervisor.VirtualMachineEffectiveGeneration(spec, override)), spec, override, running))

	// observed, without an override
	require.True(t, renderedFrom(rendered(hypervisor.VirtualMachineEffectiveGeneration(spec, nil)), spec, nil, running))
}

func TestObserveSettled(t *testing.T) {
	t.Parallel()

	errUnavailable := errors.New("domain observation unavailable")

	calls := 0

	presence, err := observeSettled(t.Context(), func(context.Context) (domainPresence, error) {
		calls++
		if calls < 3 {
			return domainPresence{}, errUnavailable
		}

		return domainPresence{present: true, running: true}, nil
	}, time.Millisecond, time.Minute)
	require.NoError(t, err)
	require.Equal(t, domainPresence{present: true, running: true}, presence)
	require.Equal(t, 3, calls)

	ctx, cancel := context.WithCancel(t.Context())

	_, err = observeSettled(ctx, func(context.Context) (domainPresence, error) {
		cancel()

		return domainPresence{}, errUnavailable
	}, time.Millisecond, time.Minute)
	require.ErrorIs(t, err, errUnavailable)
}

func TestParseTargetStorage(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		values []string
		want   storageMapping
		error  string
	}{
		"none":              {want: storageMapping{pools: map[string]string{}}},
		"every pool":        {values: []string{"local"}, want: storageMapping{all: "local", pools: map[string]string{}}},
		"one pool":          {values: []string{"pool1:local"}, want: storageMapping{pools: map[string]string{"pool1": "local"}}},
		"a pool to itself":  {values: []string{"local:local"}, want: storageMapping{pools: map[string]string{"local": "local"}}},
		"several":           {values: []string{"a:x", "b:y", "z"}, want: storageMapping{all: "z", pools: map[string]string{"a": "x", "b": "y"}}},
		"empty":             {values: []string{""}, error: "must not be empty"},
		"no source":         {values: []string{":local"}, error: "expected a pool, or source-pool:destination-pool"},
		"no destination":    {values: []string{"pool1:"}, error: "expected a pool, or source-pool:destination-pool"},
		"too many":          {values: []string{"a:b:c"}, error: "expected a pool, or source-pool:destination-pool"},
		"two for every one": {values: []string{"a", "b"}, error: `every pool is already mapped to "a"`},
		"a pool twice":      {values: []string{"a:x", "a:y"}, error: `pool "a" is already mapped to "x"`},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			mapping, err := parseTargetStorage(test.values)
			if test.error != "" {
				require.ErrorContains(t, err, test.error)

				return
			}

			require.NoError(t, err)
			require.Equal(t, test.want, mapping)
			require.Equal(t, len(test.values) == 0, mapping.empty())
		})
	}
}

func TestStorageMappingDestination(t *testing.T) {
	t.Parallel()

	mapping, err := parseTargetStorage([]string{"pool1:local", "other"})
	require.NoError(t, err)

	destination, mapped := mapping.destination("pool1")
	require.True(t, mapped)
	require.Equal(t, "local", destination, "a pool which is given wins over the pool for every pool")

	destination, mapped = mapping.destination("data")
	require.True(t, mapped)
	require.Equal(t, "other", destination)

	only, err := parseTargetStorage([]string{"pool1:local"})
	require.NoError(t, err)

	_, mapped = only.destination("data")
	require.False(t, mapped, "a pool which is not given keeps the storage it has")
}

const mappedDocument = `apiVersion: v1alpha1
kind: VirtualMachineConfig
name: vm1
powerState: running
disks:
  - name: root
    pool: pool1
  - name: data
    pool: shared
  - name: drive
    type: cdrom
guest:
  cloudInit:
    pool: pool1
    userData: "#cloud-config"
`

func TestDestinationDocumentMapsThePools(t *testing.T) {
	t.Parallel()

	const domainUUID = "c737f778-82a1-48dd-990b-67901031bcc5"

	for name, test := range map[string]struct {
		values []string
		pools  []string
		seed   string
	}{
		"none":             {pools: []string{"pool1", "shared", ""}, seed: "pool1"},
		"one pool":         {values: []string{"pool1:local"}, pools: []string{"local", "shared", ""}, seed: "local"},
		"every pool":       {values: []string{"local"}, pools: []string{"local", "local", ""}, seed: "local"},
		"a pool to itself": {values: []string{"pool1:pool1"}, pools: []string{"pool1", "shared", ""}, seed: "pool1"},
		"another pool":     {values: []string{"shared:local"}, pools: []string{"pool1", "local", ""}, seed: "pool1"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			mapping, err := parseTargetStorage(test.values)
			require.NoError(t, err)

			destination, power, err := destinationDocument([]byte(mappedDocument), domainUUID, mapping)
			require.NoError(t, err)
			require.Equal(t, "running", power)

			var document struct {
				PowerState string `yaml:"powerState"`
				UUID       string `yaml:"uuid"`
				Disks      []struct {
					Name string `yaml:"name"`
					Pool string `yaml:"pool"`
				} `yaml:"disks"`
				Guest struct {
					CloudInit struct {
						Pool     string `yaml:"pool"`
						UserData string `yaml:"userData"`
					} `yaml:"cloudInit"`
				} `yaml:"guest"`
			}

			require.NoError(t, yaml.Unmarshal(destination, &document))
			require.Equal(t, "stopped", document.PowerState)
			require.Equal(t, domainUUID, document.UUID)
			require.Equal(t, "#cloud-config", document.Guest.CloudInit.UserData, "the rest of the document is as it was")

			pools := make([]string, 0, len(document.Disks))

			for _, disk := range document.Disks {
				pools = append(pools, disk.Pool)
			}

			require.Equal(t, test.pools, pools)
			require.Equal(t, test.seed, document.Guest.CloudInit.Pool)
		})
	}
}

func disk(name, pool, path string, size uint64) hypervisor.VirtualMachineDiskStatusSpec {
	return hypervisor.VirtualMachineDiskStatusSpec{
		VirtualMachine: "vm1", Name: name, Pool: pool, SourcePath: path, Volume: pathBase(path), Size: size, Format: "raw", Phase: hypervisor.VirtualMachineDiskPhaseReady,
	}
}

func pathBase(path string) string {
	for i := len(path) - 1; i >= 0; i-- {
		if path[i] == '/' {
			return path[i+1:]
		}
	}

	return path
}

func TestPlannedCopies(t *testing.T) {
	t.Parallel()

	readOnly := disk("base", "pool1", "/var/mnt/pool1/base.raw", 1)
	readOnly.ReadOnly = true

	disks := []hypervisor.VirtualMachineDiskStatusSpec{
		disk("root", "pool1", "/var/mnt/pool1/vm1__root.raw", 10<<30),
		disk("data", "shared", "/var/mnt/shared/vm1__data.raw", 20<<30),
		readOnly,
	}

	mapping, err := parseTargetStorage([]string{"pool1:local"})
	require.NoError(t, err)

	copies, err := plannedCopies(disks, mapping, map[string]string{"local": "/var/mnt/local"})
	require.NoError(t, err)
	require.Equal(t, []diskCopy{{
		name: "root", pool: "pool1", destinationPool: "local",
		volume: "vm1__root.raw", destinationVolume: "vm1__root.raw",
		path: "/var/mnt/pool1/vm1__root.raw", destinationPath: "/var/mnt/local/vm1__root.raw",
		size: 10 << 30, format: "raw",
	}}, copies, "a disk which stays, and a read-only one, are not copied")
	require.Equal(t, "disks to copy: root (pool1 to local)", describeCopies(copies))

	notReady := disk("root", "pool1", "", 0)
	notReady.Error = "waiting for the image"

	_, err = plannedCopies([]hypervisor.VirtualMachineDiskStatusSpec{notReady}, mapping, nil)
	require.ErrorContains(t, err, `disk "root" is not ready on the source: waiting for the image`)

	copies, err = plannedCopies(disks, storageMapping{}, nil)
	require.NoError(t, err)
	require.Empty(t, copies)
}

func TestRefuseHeldTargets(t *testing.T) {
	t.Parallel()

	copies := []diskCopy{
		{name: "root", destinationPath: "/var/mnt/local/vm1__root.raw"},
		{name: "data", destinationPath: "/var/mnt/local/vm1__data.raw"},
	}

	exists := func(held ...string) func(string) (bool, error) {
		return func(path string) (bool, error) { return slices.Contains(held, path), nil }
	}

	require.NoError(t, refuseHeldTargets(copies, exists()))
	require.NoError(t, refuseHeldTargets(nil, exists("/var/mnt/local/vm1__root.raw")))

	require.EqualError(t, refuseHeldTargets(copies, exists("/var/mnt/local/vm1__data.raw")),
		`disk "data": the destination already holds /var/mnt/local/vm1__data.raw: choose another pool`)

	err := refuseHeldTargets(copies, func(string) (bool, error) { return false, errors.New("no such pool directory") })
	require.ErrorContains(t, err, "error looking for /var/mnt/local/vm1__root.raw on the destination")
}

func TestProvisionedCopies(t *testing.T) {
	t.Parallel()

	copies := []diskCopy{{name: "root", pool: "pool1", destinationPool: "local", size: 10 << 30, format: "raw"}}

	provisioned, err := provisionedCopies(copies, []hypervisor.VirtualMachineDiskStatusSpec{disk("root", "local", "/var/mnt/local/vm1__root__abc.raw", 10<<30)})
	require.NoError(t, err)
	require.Equal(t, "/var/mnt/local/vm1__root__abc.raw", provisioned[0].destinationPath, "the path the destination gave it")
	require.Equal(t, "vm1__root__abc.raw", provisioned[0].destinationVolume)

	larger := disk("root", "local", "/var/mnt/local/vm1__root.raw", 11<<30)
	_, err = provisionedCopies(copies, []hypervisor.VirtualMachineDiskStatusSpec{larger})
	require.ErrorContains(t, err, "the copy needs the same")

	other := disk("root", "local", "/var/mnt/local/vm1__root.qcow2", 10<<30)
	other.Format = "qcow2"
	_, err = provisionedCopies(copies, []hypervisor.VirtualMachineDiskStatusSpec{other})
	require.ErrorContains(t, err, `format "raw" on the source, and 10737418240 bytes in format "qcow2" on the destination`)

	for name, destination := range map[string][]hypervisor.VirtualMachineDiskStatusSpec{
		"nothing":         nil,
		"another pool":    {disk("root", "pool1", "/var/mnt/pool1/vm1__root.raw", 10<<30)},
		"not provisioned": {disk("root", "local", "", 10<<30)},
	} {
		_, err = provisionedCopies(copies, destination)
		require.ErrorContains(t, err, `provisioned no volume in storage pool "local"`, name)
	}
}

func TestDefinitionDifference(t *testing.T) {
	t.Parallel()

	const (
		source = `<domain>
  <vcpu>2</vcpu>
  <devices>
    <disk><source file="/var/mnt/pool1/vm1__root.raw"/></disk>
    <disk><source file="/var/mnt/shared/vm1__data.raw"/></disk>
    <disk><source file="/var/mnt/pool1/cloud-init-abc.iso"/></disk>
  </devices>
</domain>`
		replaced = `<domain>
  <vcpu>2</vcpu>
  <devices>
    <disk><source file="/var/mnt/local/vm1__root.raw"/></disk>
    <disk><source file="/var/mnt/shared/vm1__data.raw"/></disk>
    <disk><source file="/var/mnt/local/cloud-init-abc.iso"/></disk>
  </devices>
</domain>`
	)

	pairs := map[string]string{
		"/var/mnt/pool1/vm1__root.raw":      "/var/mnt/local/vm1__root.raw",
		"/var/mnt/pool1/cloud-init-abc.iso": "/var/mnt/local/cloud-init-abc.iso",
	}

	require.Empty(t, definitionDifference(source, replaced, pairs), "the same definition but for the paths")
	require.Empty(t, definitionDifference(source, source, nil))

	other := replaced
	other = replaceFirst(other, "/var/mnt/shared/vm1__data.raw", "/var/mnt/elsewhere/vm1__data.raw")
	require.Contains(t, definitionDifference(source, other, pairs), "/var/mnt/elsewhere/vm1__data.raw", "a path which differs elsewhere")

	other = replaceFirst(replaced, "<vcpu>2</vcpu>", "<vcpu>4</vcpu>")
	require.Contains(t, definitionDifference(source, other, pairs), "<vcpu>4</vcpu>", "a difference which is not a path")

	require.NotEmpty(t, definitionDifference(source, replaced, nil), "a path which moves with no pair is a difference")

	// two paths which swap are replaced once each
	swapped := replaceFirst(replaceFirst(replaceFirst(source, "/var/mnt/pool1/vm1__root.raw", "@"), "/var/mnt/shared/vm1__data.raw", "/var/mnt/pool1/vm1__root.raw"), "@", "/var/mnt/shared/vm1__data.raw")
	require.Empty(t, definitionDifference(source, swapped, map[string]string{
		"/var/mnt/pool1/vm1__root.raw":  "/var/mnt/shared/vm1__data.raw",
		"/var/mnt/shared/vm1__data.raw": "/var/mnt/pool1/vm1__root.raw",
	}))
}

func replaceFirst(text, from, to string) string {
	for i := 0; i+len(from) <= len(text); i++ {
		if text[i:i+len(from)] == from {
			return text[:i] + to + text[i+len(from):]
		}
	}

	return text
}

func TestPathPairs(t *testing.T) {
	t.Parallel()

	mapping, err := parseTargetStorage([]string{"pool1:local"})
	require.NoError(t, err)

	pairs := pathPairs(
		[]hypervisor.VirtualMachineDiskStatusSpec{disk("root", "pool1", "/var/mnt/pool1/vm1__root.raw", 1), disk("data", "shared", "/var/mnt/shared/vm1__data.raw", 1)},
		[]hypervisor.VirtualMachineDiskStatusSpec{disk("root", "local", "/var/mnt/local/vm1__root.raw", 1), disk("data", "shared", "/var/mnt/shared/vm1__data.raw", 1)},
		[]hypervisor.CloudInitStatusSpec{{Pool: "pool1", Path: "/var/mnt/pool1", Name: "cloud-init-abc.iso", Digest: "sha256:1"}},
		[]hypervisor.CloudInitStatusSpec{
			{Pool: "local", Path: "/var/mnt/local", Name: "cloud-init-old.iso", Digest: "sha256:0"},
			{Pool: "local", Path: "/var/mnt/local", Name: "cloud-init-def.iso", Digest: "sha256:1"},
		},
		mapping,
	)

	require.Equal(t, map[string]string{
		"/var/mnt/pool1/vm1__root.raw":      "/var/mnt/local/vm1__root.raw",
		"/var/mnt/pool1/cloud-init-abc.iso": "/var/mnt/local/cloud-init-def.iso",
	}, pairs, "only what the mapping moves, and the seed of the same content under the name its pool gives it")
}

func TestCopiedDisksAndTargets(t *testing.T) {
	t.Parallel()

	local, err := parseTargetStorage([]string{"local"})
	require.NoError(t, err)

	shared := []hypervisor.VirtualMachineDiskStatusSpec{disk("root", "pool1", "/var/mnt/pool1/vm1__root.raw", 1)}
	moved := []hypervisor.VirtualMachineDiskStatusSpec{disk("root", "local", "/var/mnt/local/vm1__root.raw", 1)}

	require.Empty(t, copiedDisks(shared, shared, storageMapping{}), "the same file on both nodes")
	require.Empty(t, copyTargets(shared, shared, storageMapping{}))

	copies := copiedDisks(shared, moved, storageMapping{})
	require.Len(t, copies, 1, "another pool, which an earlier command copied to")
	require.Equal(t, "/var/mnt/local/vm1__root.raw", copies[0].destinationPath)
	require.Equal(t, "pool1", copies[0].pool)

	// a local pool of the same name at the same path on both nodes: only the mapping tells
	require.Empty(t, copiedDisks(moved, moved, storageMapping{}))

	same, err := parseTargetStorage([]string{"local:local"})
	require.NoError(t, err)
	require.Len(t, copiedDisks(moved, moved, same), 1)
	require.Len(t, copyTargets(moved, moved, same), 1)

	// a target the destination did not finish provisioning is still a target to retire
	partial := disk("root", "local", "", 0)
	partial.Volume = "vm1__root__abc.raw"

	targets := copyTargets(shared, []hypervisor.VirtualMachineDiskStatusSpec{partial}, local)
	require.Len(t, targets, 1)
	require.Equal(t, "vm1__root__abc.raw", targets[0].destinationVolume)
	require.Equal(t, "local", targets[0].destinationPool)

	require.Equal(t, "vm1__root__abc.raw", retiredVolumes(targets, true)[0].GetName())
	require.Equal(t, "local", retiredVolumes(targets, true)[0].GetPool())
	require.Equal(t, "vm1__root.raw", retiredVolumes(targets, false)[0].GetName())
	require.Equal(t, "pool1", retiredVolumes(targets, false)[0].GetPool())
}

func TestTheTimeoutsGrowWithTheDisksToCopy(t *testing.T) {
	t.Parallel()

	require.Equal(t, destinationReadyTimeout, readyTimeout(nil))
	require.Zero(t, copyAllowance(nil))

	copies := []diskCopy{{size: 10 << 30}, {size: 1}}

	require.Equal(t, destinationReadyTimeout+11*readyTimePerGiB, readyTimeout(copies), "a started GiB counts")
	require.Equal(t, 11*copyTimePerGiB, copyAllowance(copies))
}

func TestMissingPoolError(t *testing.T) {
	t.Parallel()

	_, notFound := newTestState().Get(t.Context(), storage.NewStoragePoolStatus(storage.NamespaceName, "local-dir").Metadata())
	require.True(t, state.IsNotFoundError(notFound))

	require.EqualError(t, missingPoolError("local-dir", "node-2", notFound),
		`storage pool "local-dir" does not exist on node-2: give the pool to copy its disks to with --target-storage local-dir:<pool>`)

	other := errors.New("connection lost")

	require.ErrorIs(t, missingPoolError("local-dir", "node-2", other), other)
	require.ErrorContains(t, missingPoolError("local-dir", "node-2", other), `error getting storage pool "local-dir" on the destination`)
}
