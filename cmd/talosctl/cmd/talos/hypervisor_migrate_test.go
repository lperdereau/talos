// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package talos //nolint:testpackage // to test unexported function

import (
	"context"
	"errors"
	"net/netip"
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

	destination, declared, err := destinationDocument(document, domainUUID)
	require.NoError(t, err)
	require.Equal(t, "running", declared, "the power state the source declares")

	var fields map[string]any

	require.NoError(t, yaml.Unmarshal(destination, &fields))
	require.Equal(t, "stopped", fields["powerState"], "whatever the source says")
	require.Equal(t, domainUUID, fields["uuid"])
	require.Equal(t, "first", fields["name"])
	require.Equal(t, "VirtualMachineConfig", fields["kind"])

	_, _, err = destinationDocument(document, "")
	require.ErrorContains(t, err, "error reading the UUID of the domain on the source")

	_, _, err = destinationDocument(document, "00000000-0000-0000-0000-000000000000")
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
		"restart":               {change: func(f *hypervisorMigrateFlags) { f.restart = true }},
		"dry run":               {change: func(f *hypervisorMigrateFlags) { f.dryRun = true }},
		"abort":                 {change: func(f *hypervisorMigrateFlags) { f.abort = true }},
		"no destination":        {change: func(f *hypervisorMigrateFlags) { f.to = "" }, error: "--to is required"},
		"no timeout":            {change: func(f *hypervisorMigrateFlags) { f.timeout = 0 }, error: "--timeout must be positive"},
		"negative downtime":     {change: func(f *hypervisorMigrateFlags) { f.maxDowntime = -time.Second }, error: "must not be negative"},
		"fractional downtime":   {change: func(f *hypervisorMigrateFlags) { f.maxDowntime = 1500 * time.Microsecond }, error: "whole number of milliseconds"},
		"restart with bwlimit":  {change: func(f *hypervisorMigrateFlags) { f.restart, f.bwlimit = true, 10 }, error: "apply to a live move"},
		"restart with downtime": {change: func(f *hypervisorMigrateFlags) { f.restart, f.maxDowntime = true, time.Second }, error: "apply to a live move"},
		"abort with restart":    {change: func(f *hypervisorMigrateFlags) { f.abort, f.restart = true, true }, error: "--abort cannot be combined with --restart"},
		"abort with dry run":    {change: func(f *hypervisorMigrateFlags) { f.abort, f.dryRun = true, true }, error: "--abort cannot be combined with --dry-run"},
		"abort with bwlimit":    {change: func(f *hypervisorMigrateFlags) { f.abort, f.bwlimit = true, 1 }, error: "--abort cannot be combined with --bwlimit"},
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
