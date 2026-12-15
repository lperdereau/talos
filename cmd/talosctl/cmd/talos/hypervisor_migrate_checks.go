// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package talos

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/cosi-project/runtime/pkg/state"
	"go.yaml.in/yaml/v4"

	"github.com/siderolabs/talos/pkg/flags"
	"github.com/siderolabs/talos/pkg/machinery/client"
	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
	"github.com/siderolabs/talos/pkg/machinery/resources/hardware"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
	"github.com/siderolabs/talos/pkg/machinery/resources/network"
	"github.com/siderolabs/talos/pkg/reporter"
)

type hypervisorMigrateFlags struct {
	to                   string
	restart              bool
	allowUnsafeDiskCache bool
	timeout              time.Duration
	bwlimit              uint
	maxDowntime          time.Duration
	dryRun               bool
	abort                bool
	progressTimeout      time.Duration
	completionTimeout    time.Duration
	targetStorage        []string
	// timeoutSet says --timeout was given, so it is not extended for the disks to copy
	timeoutSet bool

	progress flags.PflagExtended[reporter.OutputMode]
}

func (f hypervisorMigrateFlags) progressMode() reporter.OutputMode {
	if f.progress == nil {
		return reporter.OutputModeAuto
	}

	return f.progress.Value()
}

func (f hypervisorMigrateFlags) validate() error {
	switch {
	case f.to == "":
		return errors.New("--to is required")
	case f.timeout <= 0:
		return errors.New("--timeout must be positive")
	case f.maxDowntime < 0:
		return errors.New("--max-downtime must not be negative")
	case f.maxDowntime%time.Millisecond != 0:
		return errors.New("--max-downtime must be a whole number of milliseconds")
	}

	if err := f.validateTimeouts(); err != nil {
		return err
	}

	if f.abort {
		return f.validateAbort()
	}

	return f.validateMove()
}

func (f hypervisorMigrateFlags) validateMove() error {
	mapping, err := f.storageMapping()
	if err != nil {
		return err
	}

	switch {
	case !f.restart:
	case mapping.empty() && f.liveOptions():
		return errors.New("--bwlimit, --max-downtime, --progress-timeout and --completion-timeout apply to a live move, not to --restart")
	case f.maxDowntime != 0:
		// the guest is powered off before its disks are copied: no pause is left to bound
		return errors.New("--max-downtime applies to a live move, not to --restart")
	}

	return nil
}

func (f hypervisorMigrateFlags) storageMapping() (storageMapping, error) {
	return parseTargetStorage(f.targetStorage)
}

func (f hypervisorMigrateFlags) liveOptions() bool {
	return f.bwlimit != 0 || f.maxDowntime != 0 || f.progressTimeout != 0 || f.completionTimeout != 0
}

func (f hypervisorMigrateFlags) validateTimeouts() error {
	if f.progressTimeout < 0 || f.completionTimeout < 0 {
		return errors.New("--progress-timeout and --completion-timeout must not be negative")
	}

	return nil
}

func (f hypervisorMigrateFlags) validateAbort() error {
	conflicts := map[string]bool{
		"--restart":                 f.restart,
		"--allow-unsafe-disk-cache": f.allowUnsafeDiskCache,
		"--bwlimit":                 f.bwlimit != 0,
		"--max-downtime":            f.maxDowntime != 0,
		"--progress-timeout":        f.progressTimeout != 0,
		"--completion-timeout":      f.completionTimeout != 0,
		"--dry-run":                 f.dryRun,
		"--target-storage":          len(f.targetStorage) != 0,
	}

	for _, name := range slices.Sorted(func(yield func(string) bool) {
		for name, set := range conflicts {
			if set && !yield(name) {
				return
			}
		}
	}) {
		return fmt.Errorf("--abort cannot be combined with %s", name)
	}

	return nil
}

// nodeMigrationAddress returns the address other nodes reach a node on: the first of its default node addresses.
func nodeMigrationAddress(ctx context.Context, c *client.Client) (netip.Addr, error) {
	addresses, err := safe.StateGetByID[*network.NodeAddress](ctx, c.State(), network.NodeAddressDefaultID)
	if err != nil {
		return netip.Addr{}, err
	}

	return firstAddress(addresses.TypedSpec().Addresses)
}

func firstAddress(addresses []netip.Prefix) (netip.Addr, error) {
	if len(addresses) == 0 {
		return netip.Addr{}, errors.New("the node has no address")
	}

	return addresses[0].Addr().Unmap(), nil
}

func observedStopped(ctx context.Context, c *client.Client, name string) (bool, error) {
	status, err := safe.StateGetByID[*hypervisor.VirtualMachineStatus](ctx, c.State(), name)
	if state.IsNotFoundError(err) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("error reading the status of the virtual machine on the source: %w", err)
	}

	return status.TypedSpec().PowerState == hypervisorhelpers.VirtualMachinePowerStateStopped, nil
}

type interfaceLink struct {
	Name string `yaml:"name"`
	Link string `yaml:"link"`
}

func documentInterfaces(document []byte) ([]interfaceLink, error) {
	var parsed struct {
		Networking struct {
			Interfaces []interfaceLink `yaml:"interfaces"`
		} `yaml:"networking"`
	}

	if err := yaml.Unmarshal(document, &parsed); err != nil {
		return nil, fmt.Errorf("error reading the interfaces of the virtual machine: %w", err)
	}

	return parsed.Networking.Interfaces, nil
}

func missingLinks(interfaces []interfaceLink, links safe.List[*network.LinkStatus]) []interfaceLink {
	resolver := network.NewLinkResolver(links.All)

	var missing []interfaceLink

	for _, iface := range interfaces {
		if _, found := resolver.ResolveChecked(iface.Link); !found {
			missing = append(missing, iface)
		}
	}

	return missing
}

func destinationHasLinks(ctx context.Context, c *client.Client, document []byte) error {
	interfaces, err := documentInterfaces(document)
	if err != nil {
		return err
	}

	if len(interfaces) == 0 {
		return nil
	}

	links, err := safe.StateListAll[*network.LinkStatus](ctx, c.State())
	if err != nil {
		return fmt.Errorf("error listing the links on the destination: %w", err)
	}

	missing := missingLinks(interfaces, links)
	if len(missing) == 0 {
		return nil
	}

	descriptions := make([]string, 0, len(missing))

	for _, iface := range missing {
		descriptions = append(descriptions, fmt.Sprintf("%q (interface %q)", iface.Link, iface.Name))
	}

	return fmt.Errorf("the destination has no host link %s", strings.Join(descriptions, ", "))
}

// usesHostCPU tells whether a domain definition asks for the CPU of the host as it is, which cannot move to other processors.
func usesHostCPU(domainXML string) (bool, error) {
	var domain struct {
		CPU struct {
			Mode string `xml:"mode,attr"`
		} `xml:"cpu"`
	}

	if err := xml.Unmarshal([]byte(domainXML), &domain); err != nil {
		return false, fmt.Errorf("error reading the CPU mode of the definition: %w", err)
	}

	return domain.CPU.Mode == hypervisorhelpers.VirtualMachineProfileCPUModeHostPassthrough.String(), nil
}

func processorModels(processors safe.List[*hardware.Processor]) []string {
	models := make([]string, 0, processors.Len())

	for processor := range processors.All() {
		models = append(models, processor.TypedSpec().ProductName)
	}

	slices.Sort(models)

	return models
}

func sameProcessors(source, destination []string) error {
	if slices.Equal(source, destination) {
		return nil
	}

	return fmt.Errorf("the virtual machine uses the CPU of the host it runs on (cpu mode host-passthrough), "+
		"and the nodes have different processors: source [%s], destination [%s]; "+
		"use a portable CPU profile (host-model, or a named CPU model) so that the guest can move",
		strings.Join(source, ", "), strings.Join(destination, ", "))
}

func sameProcessorsIfNeeded(srcCtx, dstCtx context.Context, c *client.Client, name string) (bool, error) {
	definition, err := safe.StateGetByID[*hypervisor.VirtualMachineDomainSpec](srcCtx, c.State(), name)
	if err != nil {
		return false, fmt.Errorf("error reading the definition on the source: %w", err)
	}

	host, err := usesHostCPU(definition.TypedSpec().DomainXML)
	if err != nil || !host {
		return false, err
	}

	source, err := safe.StateListAll[*hardware.Processor](srcCtx, c.State())
	if err != nil {
		return false, fmt.Errorf("error listing the processors on the source: %w", err)
	}

	destination, err := safe.StateListAll[*hardware.Processor](dstCtx, c.State())
	if err != nil {
		return false, fmt.Errorf("error listing the processors on the destination: %w", err)
	}

	return true, sameProcessors(processorModels(source), processorModels(destination))
}
