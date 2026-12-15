// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package talos

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"path/filepath"
	"strings"
	"time"

	"github.com/cosi-project/runtime/pkg/resource"
	"github.com/cosi-project/runtime/pkg/resource/meta"
	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/cosi-project/runtime/pkg/state"
	"github.com/spf13/cobra"
	"go.yaml.in/yaml/v4"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/siderolabs/talos/cmd/talosctl/pkg/talos/safeout"
	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/client"
	"github.com/siderolabs/talos/pkg/machinery/config/configpatcher"
	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
	"github.com/siderolabs/talos/pkg/machinery/resources/config"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
	"github.com/siderolabs/talos/pkg/machinery/resources/storage"
	"github.com/siderolabs/talos/pkg/reporter"
)

var hypervisorMigrateCmdFlags = hypervisorMigrateFlags{progress: reporter.NewOutputModeFlag()}

// hypervisorMigrateCmd represents the hypervisor migrate command.
var hypervisorMigrateCmd = &cobra.Command{
	Use:   "migrate <vm-name> --to <node>",
	Short: "Move a virtual machine to another node",
	Long: `Moves a virtual machine declared on the node given with --nodes to the node given with --to.
Both nodes are given by name or by address. The disks of the virtual machine must be on storage both nodes mount,
unless --target-storage copies them to another storage pool of the destination.

The move is checked first: the VirtualMachineConfig document must be on the source and not on the destination,
the storage must be the same on both nodes, the host links of the virtual machine's interfaces must exist
on the destination, and a virtual machine which uses the host CPU (host-passthrough) needs the same processors
on both nodes. With --dry-run, nothing else is done.

With --target-storage, each disk in a pool which is given is copied to the destination pool, and so is the cloud-init seed, which
the destination builds again. The destination must have the pool ready, and must not hold the volume the disk will have there:
a volume which is there is refused, never overwritten. The previous copies are renamed once the move is over, on the source after
a move and on the destination after a move which is withdrawn: they are not deleted, and the command tells where they are.
A live move copies them while the guest runs. A virtual machine which is stopped, or is moved with --restart, is moved
with its guest paused and never running: it is created paused on the source, and migrated with its disks. --timeout covers the copy.

The destination is then prepared: the VirtualMachineConfig document is copied to its configuration, stopped
and with the UUID of the domain on the source, and its disks and cloud-init seed are made ready without starting anything.
The nodes talk to each other through a TLS 1.3 tunnel keyed for this move alone, through the Talos API:
a firewall must allow one TCP port, chosen at random, from the source node to the destination node.

By default the move is live: the guest keeps running while its memory is copied, at the pace --bwlimit allows,
and is paused for at most --max-downtime at the end. With --restart, the guest is asked to power itself off
and is started again on the destination. A virtual machine which is stopped is moved without being started,
whatever the flags. --bwlimit, --progress-timeout and --completion-timeout also apply to the copy of the disks of such a move.
The document is then removed from the source node's configuration, and the document
on the destination takes the power state the source declared.

The source node watches a live move by itself: it aborts it when nothing is transferred for --progress-timeout,
or when it lasts longer than --completion-timeout (by default 150 seconds per GiB of data to transfer).

A move which was interrupted, by a command which died for example, is recognized when the command is run again:
a leftover on the destination is withdrawn and the move starts afresh, and a guest which already moved
is settled by finishing the move.

Interrupting the command during a live move aborts the migration: the virtual machine stays on the source node.
The same can be asked from another terminal with --abort, against the source node.`,
	Args: cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) (result error) {
		factory, err := NewClientFactory(cmd.Context(), nil)
		if err != nil {
			return fmt.Errorf("error creating hypervisor client: %w", err)
		}

		defer func() { result = errors.Join(result, factory.Close()) }()

		ctx, c, source, err := factory.BuildClientEnforceSingleNode(cmd.Context(), "talosctl hypervisor migrate")
		if err != nil {
			return err
		}

		hypervisorMigrateCmdFlags.timeoutSet = cmd.Flags().Changed("timeout")

		return migrateVirtualMachine(ctx, c, source, args[0])
	},
}

// vmMigration is one move of a virtual machine from a source node to a destination node.
type vmMigration struct {
	c    *client.Client
	name string

	hypervisor machine.HypervisorServiceClient

	// source and destination are the nodes as named by the operator, the addresses are what the nodes reach each other on
	source, destination         string
	sourceAddr, destinationAddr netip.Addr

	flags   hypervisorMigrateFlags
	mapping storageMapping

	interrupted context.Context //nolint:containedctx

	// srcCtx and dstCtx address the two nodes within ctx, or within a fresh timeout once the guest moved
	// though the migration call failed
	ctx            context.Context //nolint:containedctx
	srcCtx, dstCtx context.Context //nolint:containedctx

	rep     *reporter.Reporter
	started time.Time
	port    uint32
	checks  []string
	last    *machine.VirtualMachineMigrateResponse

	// copies are the disks copied to another storage pool of the destination, and destinationXML is the definition it renders
	copies         []diskCopy
	destinationXML string

	// the source node pins the certificate of the tunnel to the destination, and presents the token on it
	certificate, token []byte
}

// migrationPlan is what the checks found out about the move.
type migrationPlan struct {
	document []byte
	// destination is the document written to the destination: stopped, with the UUID of the domain on the source
	destination []byte
	// power is the power state the document on the destination ends with
	power string
	// stopped says the source observes the virtual machine stopped
	stopped bool
	// guestMoved says the guest left the source already: the move only has to be finished
	guestMoved bool
	// copies are the disks to copy to another storage pool of the destination
	copies []diskCopy
	// offline says the disks are copied with the guest paused, which never runs: the virtual machine is stopped, or restarted
	offline bool
}

func migrateVirtualMachine(ctx context.Context, c *client.Client, source, name string) error {
	flags := hypervisorMigrateCmdFlags

	if err := flags.validate(); err != nil {
		return err
	}

	mapping, err := flags.storageMapping()
	if err != nil {
		return err
	}

	timed, cancel := context.WithTimeout(ctx, flags.timeout)
	defer cancel()

	m := &vmMigration{
		mapping:     mapping,
		c:           c,
		hypervisor:  c.HypervisorService(),
		name:        name,
		source:      source,
		destination: flags.to,
		flags:       flags,
		interrupted: ctx,
		ctx:         timed,
		srcCtx:      client.WithNode(timed, source),
		dstCtx:      client.WithNode(timed, flags.to),
		started:     time.Now(),
		rep: reporter.New(
			reporter.WithOutputMode(flags.progressMode()),
			reporter.WithLineFilter(safeout.String),
		),
	}

	if flags.abort {
		return m.abortRunning()
	}

	if err := m.resolveAddresses(); err != nil {
		return err
	}

	plan, err := m.check()
	if err != nil {
		return err
	}

	if flags.dryRun {
		m.reportf("dry run: nothing was changed")

		return nil
	}

	if !flags.timeoutSet && len(plan.copies) > 0 {
		defer m.extendTimeout(copyAllowance(plan.copies))()
	}

	if plan.guestMoved {
		return m.complete(plan)
	}

	return m.run(plan)
}

// extendTimeout gives the command the time to copy the disks, which --timeout covers, and returns the function which releases it.
func (m *vmMigration) extendTimeout(allowance time.Duration) context.CancelFunc {
	ctx, cancel := context.WithDeadline(m.interrupted, m.started.Add(m.flags.timeout+allowance))

	m.ctx, m.srcCtx, m.dstCtx = ctx, client.WithNode(ctx, m.source), client.WithNode(ctx, m.destination)

	return cancel
}

func (m *vmMigration) run(plan migrationPlan) error {
	if err := m.prepare(plan); err != nil {
		return err
	}

	release := func() {}

	defer func() { release() }()

	var err error

	switch {
	case plan.offline:
		release, err = m.moveOffline(plan.stopped)
	case plan.stopped:
		m.reportf("the virtual machine is stopped: it is moved without being started")
	case m.flags.restart:
		err = m.moveCold()
	default:
		release, err = m.moveLive()
	}

	if err != nil {
		return err
	}

	return m.complete(plan)
}

// complete removes the virtual machine from the source and gives the destination the power state the source declared.
func (m *vmMigration) complete(plan migrationPlan) error {
	if (plan.offline || (!plan.stopped && !m.flags.restart)) && !plan.guestMoved {
		if err := m.waitClaimed(); err != nil {
			return err
		}
	}

	if err := m.removeFromSource(); err != nil {
		return err
	}

	if plan.offline {
		return m.finishOffline(plan.power, plan.stopped)
	}

	return m.finish(plan.power, plan.stopped)
}

func (m *vmMigration) reportf(format string, args ...any) {
	m.rep.Report(reporter.Update{Message: fmt.Sprintf(format, args...), Status: reporter.StatusSucceeded})
}

func (m *vmMigration) warnf(format string, args ...any) {
	m.rep.Report(reporter.Update{Message: fmt.Sprintf(format, args...), Status: reporter.StatusSkip})
}

func (m *vmMigration) resolveAddresses() error {
	var err error

	if m.sourceAddr, err = nodeMigrationAddress(m.srcCtx, m.c); err != nil {
		return fmt.Errorf("error resolving the address of the source node %s: %w", m.source, err)
	}

	if m.destinationAddr, err = nodeMigrationAddress(m.dstCtx, m.c); err != nil {
		return fmt.Errorf("error resolving the address of the destination node %s: %w", m.destination, err)
	}

	if m.sourceAddr == m.destinationAddr {
		return fmt.Errorf("the source and destination nodes are the same (%s)", m.sourceAddr)
	}

	return nil
}

func (m *vmMigration) passed(check string) {
	m.checks = append(m.checks, check)
}

// check refuses a destination which would not run the virtual machine on the same storage, or as it is defined.
//
// A destination which declares it already is a leftover of an earlier move, which is withdrawn, or is refused.
func (m *vmMigration) check() (migrationPlan, error) {
	srcBody, err := readMachineConfigBody(m.srcCtx, m.c)
	if err != nil {
		return migrationPlan{}, fmt.Errorf("error reading source configuration: %w", err)
	}

	document, err := virtualMachineDocument(srcBody, m.name)
	if err != nil {
		return m.resumeSourceRemoved(fmt.Errorf("source node: %w", err))
	}

	dstBody, err := readMachineConfigBody(m.dstCtx, m.c)
	if err != nil {
		return migrationPlan{}, fmt.Errorf("error reading destination configuration: %w", err)
	}

	if destinationDocumentFound, docErr := virtualMachineDocument(dstBody, m.name); docErr == nil {
		resumed, resumeErr := m.resume(document, destinationDocumentFound)
		if resumeErr != nil || resumed.guestMoved {
			return resumed, resumeErr
		}
	}

	m.passed("declared on source only")

	stopped, err := observedStopped(m.srcCtx, m.c, m.name)
	if err != nil {
		return migrationPlan{}, err
	}

	copies, err := m.checkStorage()
	if err != nil {
		return migrationPlan{}, err
	}

	if err = m.checkHost(document); err != nil {
		return migrationPlan{}, err
	}

	m.reportf("checks passed: %s", strings.Join(m.checks, ", "))

	return m.plan(document, stopped, copies)
}

// checkStorage checks that the disks which stay are on the same storage on both nodes, and that the destination can receive the ones which are copied.
func (m *vmMigration) checkStorage() ([]diskCopy, error) {
	shared, err := sameStorage(m.srcCtx, m.dstCtx, m.c, m.name, m.destination, m.mapping)
	if err != nil {
		return nil, err
	}

	if shared > 0 || m.mapping.empty() {
		m.passed("same storage")
	}

	if m.mapping.empty() {
		return nil, nil
	}

	return m.checkTargets()
}

// checkTargets checks that the destination can receive the disks the mapping sends to another storage pool.
func (m *vmMigration) checkTargets() ([]diskCopy, error) {
	disks, err := vmDisks(m.srcCtx, m.c, m.name)
	if err != nil {
		return nil, fmt.Errorf("error reading the disks on the source: %w", err)
	}

	seeds, err := vmSeeds(m.srcCtx, m.c, m.name)
	if err != nil {
		return nil, fmt.Errorf("error reading the cloud-init seeds on the source: %w", err)
	}

	targets, err := destinationPools(m.dstCtx, m.c, m.mapping, vmPools(disks, seeds))
	if err != nil {
		return nil, err
	}

	copies, err := plannedCopies(disks, m.mapping, targets)
	if err != nil {
		return nil, err
	}

	if err = refuseHeldTargets(copies, func(path string) (bool, error) { return pathExists(m.dstCtx, m.c, path) }); err != nil {
		return nil, err
	}

	if len(copies) > 0 {
		m.passed(describeCopies(copies))
	}

	return copies, nil
}

func (m *vmMigration) plan(document []byte, stopped bool, copies []diskCopy) (migrationPlan, error) {
	domainSpec, err := safe.StateGetByID[*hypervisor.VirtualMachineDomainSpec](m.srcCtx, m.c.State(), m.name)
	if err != nil {
		return migrationPlan{}, fmt.Errorf("error reading the definition of %q on the source: %w", m.name, err)
	}

	destination, declared, err := destinationDocument(document, domainSpec.TypedSpec().UUID, m.mapping)
	if err != nil {
		return migrationPlan{}, err
	}

	return migrationPlan{
		document:    document,
		destination: destination,
		power:       declared,
		stopped:     stopped,
		copies:      copies,
		offline:     len(copies) > 0 && (stopped || m.flags.restart),
	}, nil
}

func destinationDocument(document []byte, domainUUID string, mapping storageMapping) ([]byte, string, error) {
	if err := hypervisorhelpers.ValidateUUID(domainUUID); err != nil {
		return nil, "", fmt.Errorf("error reading the UUID of the domain on the source: %w", err)
	}

	var fields map[string]any

	if err := yaml.Unmarshal(document, &fields); err != nil {
		return nil, "", fmt.Errorf("error decoding the virtual machine document: %w", err)
	}

	declared, _ := fields["powerState"].(string)
	if declared == "" {
		return nil, "", errors.New("the virtual machine document declares no power state")
	}

	fields["powerState"] = hypervisorhelpers.PowerStateStopped.String()
	fields["uuid"] = domainUUID

	mapPools(fields, mapping)

	destination, err := yaml.Marshal(fields)
	if err != nil {
		return nil, "", fmt.Errorf("error encoding the virtual machine document: %w", err)
	}

	return destination, declared, nil
}

// mapPools gives the disks and the cloud-init seed of a document the pool the mapping sends theirs to.
func mapPools(fields map[string]any, mapping storageMapping) {
	remap := func(fields map[string]any) {
		if pool, ok := fields["pool"].(string); ok {
			if destination, mapped := mapping.destination(pool); mapped {
				fields["pool"] = destination
			}
		}
	}

	disks, _ := fields["disks"].([]any)
	for _, disk := range disks {
		if fields, ok := disk.(map[string]any); ok {
			remap(fields)
		}
	}

	guest, _ := fields["guest"].(map[string]any)
	if cloudInit, ok := guest["cloudInit"].(map[string]any); ok {
		remap(cloudInit)
	}
}

func (m *vmMigration) checkHost(document []byte) error {
	if err := destinationHasLinks(m.dstCtx, m.c, document); err != nil {
		return err
	}

	m.passed("host links")

	if _, err := sameProcessorsIfNeeded(m.srcCtx, m.dstCtx, m.c, m.name); err != nil {
		return err
	}

	m.passed("CPU")

	return nil
}

func (m *vmMigration) prepare(plan migrationPlan) error {
	incoming, err := m.c.HypervisorService().MigrateIncoming(m.dstCtx, &machine.VirtualMachineMigrateIncomingRequest{
		Name:          m.name,
		SourceAddress: m.sourceAddr.String(),
		Offline:       plan.offline,
	})
	if err != nil {
		return fmt.Errorf("error preparing destination: %w", err)
	}

	m.port = incoming.GetPort()
	m.certificate = incoming.GetCertificate()
	m.token = incoming.GetToken()
	m.reportf("destination prepared: encrypted tunnel on port %d", m.port)

	dstBody, err := readMachineConfigBody(m.dstCtx, m.c)
	if err != nil {
		return m.abort(fmt.Errorf("error reading destination configuration: %w", err))
	}

	if err = patchMachineConfig(m.dstCtx, m.c, dstBody, plan.destination); err != nil {
		return m.abort(fmt.Errorf("error declaring on destination: %w", err))
	}

	readyCtx, readyCancel := context.WithTimeout(m.dstCtx, readyTimeout(plan.copies))

	err = waitResource(readyCtx, m.c, m.name, func(spec *hypervisor.VirtualMachineDomainSpec) bool {
		return spec.TypedSpec().PowerState == hypervisorhelpers.PowerStateIncoming.String() && spec.TypedSpec().DomainXML != ""
	})

	readyCancel()

	if err != nil {
		return m.abort(fmt.Errorf("error waiting for the destination to be ready: %w%s", err, notReadyDisks(m.dstCtx, m.c, m.name)))
	}

	if err = m.checkReady(plan.copies); err != nil {
		return m.abort(err)
	}

	m.reportf("destination ready: disks and seed held, same definition")

	return nil
}

// abort withdraws the virtual machine from the destination, leaving the source as it is.
//
// It has a timeout of its own, as the move may have failed because its own ran out.
func (m *vmMigration) abort(cause error) error {
	errs := []error{cause}

	cleanup, cancel := context.WithTimeout(context.WithoutCancel(m.ctx), 2*time.Minute)
	defer cancel()

	ctx := client.WithNode(cleanup, m.destination)

	// read while the destination still declares the virtual machine
	targets, err := m.copyTargets(client.WithNode(cleanup, m.source), ctx)
	errs = append(errs, err)

	// the document on the destination says stopped, so dropping the override cannot start anything
	_, err = m.endMigration(ctx, nil)
	errs = append(errs, err)

	body, err := readMachineConfigBody(ctx, m.c)
	if err != nil {
		return errors.Join(append(errs, err)...)
	}

	if _, err = virtualMachineDocument(body, m.name); err == nil {
		errs = append(errs, patchMachineConfig(ctx, m.c, body, deleteVirtualMachineDocument(m.name)))
	}

	return errors.Join(append(errs, m.retireCopyTargets(ctx, targets))...)
}

// copyTargets finds the volumes the destination holds for the disks it received a copy of.
func (m *vmMigration) copyTargets(srcCtx, dstCtx context.Context) ([]diskCopy, error) {
	source, err := vmDisks(srcCtx, m.c, m.name)
	if err != nil {
		return nil, fmt.Errorf("error reading the disks on the source: %w", err)
	}

	// the source records the copies when the migration starts: a command which aborts another one is given no mapping
	status, found, err := m.sourceStatusIn(srcCtx)
	if err != nil {
		return nil, err
	}

	if recorded := startedCopies(status, found, source); recorded != nil {
		return recorded, nil
	}

	if m.copies != nil {
		return m.copies, nil
	}

	destination, err := vmDisks(dstCtx, m.c, m.name)
	if err != nil {
		return nil, fmt.Errorf("error reading the disks on the destination: %w", err)
	}

	return copyTargets(source, destination, m.mapping), nil
}

// retireCopyTargets renames the incomplete copies on the destination, once it does not declare the virtual machine.
func (m *vmMigration) retireCopyTargets(ctx context.Context, targets []diskCopy) error {
	if len(targets) == 0 {
		return nil
	}

	if err := waitGone[*hypervisor.VirtualMachineSpec](ctx, m.c, m.name); err != nil {
		return fmt.Errorf("error waiting for the destination to remove the virtual machine: %w", err)
	}

	response, err := m.endMigration(ctx, retiredVolumes(targets, true))
	if err != nil {
		return fmt.Errorf("error retiring the incomplete copies on the destination: %w", err)
	}

	m.reportRetired(response, targets, m.destination, "the incomplete copy of disk %s stays on %s as %s", true)

	return nil
}

// reportRetired says where the volumes which were renamed are, on the destination or on the source.
func (m *vmMigration) reportRetired(response *machine.VirtualMachineMigrateEndResponse, copies []diskCopy, node, format string, onDestination bool) {
	for _, retired := range response.GetRetired() {
		for _, c := range copies {
			pool, volume, path := c.pool, c.volume, c.path

			if onDestination {
				pool, volume, path = c.destinationPool, c.destinationVolume, c.destinationPath
			}

			if retired.GetPool() != pool || retired.GetName() != volume {
				continue
			}

			if path == "" {
				// a copy known by its volume only: its pool is not looked up here
				m.reportf(format, c.name, node, retired.GetRetiredName()+" in storage pool "+pool)

				continue
			}

			m.reportf(format, c.name, node, filepath.Join(filepath.Dir(path), retired.GetRetiredName()))
		}
	}
}

func (m *vmMigration) endMigration(ctx context.Context, retired []*machine.VirtualMachineVolume) (*machine.VirtualMachineMigrateEndResponse, error) {
	return m.c.HypervisorService().MigrateEnd(ctx, &machine.VirtualMachineMigrateEndRequest{Name: m.name, RetiredVolumes: retired})
}

func (m *vmMigration) moveCold() error {
	if _, err := m.c.HypervisorService().Stop(m.srcCtx, &machine.VirtualMachineStopRequest{Name: m.name}); err != nil {
		return m.abort(fmt.Errorf("error stopping on source: %w", err))
	}

	m.reportf("asked the guest to power off on the source")

	if err := waitResource(m.srcCtx, m.c, m.name, func(status *hypervisor.VirtualMachineStatus) bool {
		return status.TypedSpec().PowerState == hypervisorhelpers.VirtualMachinePowerStateStopped
	}); err != nil {
		return m.abort(fmt.Errorf("error waiting for the guest to power off: %w (it may still be running on the source)", err))
	}

	m.reportf("stopped on the source")

	return nil
}

// moveLive migrates the running guest.
//
// A failed migration is not taken at its word: libvirt may have finished the move all the same, and withdrawing
// the destination would then destroy the guest. The returned function releases the timeout such a move goes on with.
func (m *vmMigration) moveLive() (context.CancelFunc, error) {
	return m.migrate(false)
}

// moveOffline copies the disks of a virtual machine whose guest does not run, which the source node migrates paused.
//
// A guest which runs is asked to power itself off first, as for a restart.
func (m *vmMigration) moveOffline(stopped bool) (context.CancelFunc, error) {
	if stopped {
		m.reportf("the virtual machine is stopped: its disks are copied with the guest paused")
	} else if err := m.moveCold(); err != nil {
		return func() {}, err
	}

	return m.migrate(true)
}

func (m *vmMigration) migrate(offline bool) (context.CancelFunc, error) {
	err := m.migrateWithProgress(offline)
	if err == nil {
		// a migration the destination does not confirm is checked the way a failed one is
		if err = m.reportCompletion(offline); err == nil {
			return func() {}, nil
		}
	}

	// an interrupt cancels the call, not the migration the source node runs, which is aborted explicitly;
	// the timeout running out is not an interrupt: the migration is left to finish or fail by itself
	if m.interrupted.Err() != nil {
		m.warnf("interrupted: asking the source node to abort the migration")

		if abortErr := m.requestAbort(interruptAbortAttempts); abortErr != nil {
			m.warnf("could not abort the migration: %v", abortErr)
		}
	}

	arrived, release, err := m.checkOutcome(fmt.Errorf("error migrating: %w", err), offline)
	if err == nil && !arrived {
		err = errors.New("migrate: the virtual machine is still on the source node")
	}

	return release, err
}

const (
	// the migration may not have reached libvirt yet when the operator interrupts.
	interruptAbortAttempts = 5
	abortRetryDelay        = 500 * time.Millisecond
	abortCallTimeout       = 30 * time.Second
)

// requestAbort asks the source node to abort the migration, retrying while it is not under way yet.
//
// It has a context of its own, as the one of the move may be canceled.
func (m *vmMigration) requestAbort(attempts int) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(m.ctx), abortCallTimeout)
	defer cancel()

	ctx = client.WithNode(ctx, m.source)

	var err error

	for attempt := range attempts {
		if attempt > 0 {
			time.Sleep(abortRetryDelay)
		}

		if _, err = m.hypervisor.MigrateAbort(ctx, &machine.VirtualMachineMigrateAbortRequest{Name: m.name}); err == nil {
			return nil
		}

		if status.Code(err) != codes.FailedPrecondition {
			break
		}
	}

	return err
}

func (m *vmMigration) checkOutcome(cause error, offline bool) (bool, context.CancelFunc, error) {
	if offline {
		return m.checkOfflineOutcome(cause)
	}

	return m.checkLiveOutcome(cause)
}

// checkLiveOutcome finds out where the virtual machine is after a live move failed (cause) or was aborted (nil cause).
//
// When it stayed on the source node, the destination is withdrawn. When it arrived on the destination,
// the move is to be finished, and release frees the fresh timeout to do it in.
func (m *vmMigration) checkLiveOutcome(cause error) (arrived bool, release context.CancelFunc, err error) {
	arrived, waitErr := waitSingleDomain(m.ctx, m.c, m.source, m.destination, m.name)

	return m.outcome(arrived, waitErr, cause)
}

// checkOfflineOutcome does what checkLiveOutcome does for an offline move, which has no running guest to look for:
// the source node tells how its migration ended.
func (m *vmMigration) checkOfflineOutcome(cause error) (arrived bool, release context.CancelFunc, err error) {
	arrived, waitErr := m.waitOfflineOutcome()

	return m.outcome(arrived, waitErr, cause)
}

func (m *vmMigration) outcome(arrived bool, waitErr, cause error) (bool, context.CancelFunc, error) {
	if waitErr != nil {
		if cause == nil {
			return false, func() {}, waitErr
		}

		return false, func() {}, fmt.Errorf("%w; %w", cause, waitErr)
	}

	if !arrived {
		return false, func() {}, m.abort(cause)
	}

	if cause == nil {
		m.warnf("the virtual machine had already moved to the destination")
	} else {
		m.warnf("the migration call failed (%v), but the virtual machine is on the destination", cause)
	}

	fresh, cancel := context.WithTimeout(context.WithoutCancel(m.ctx), outcomeTimeout)
	m.srcCtx, m.dstCtx = client.WithNode(fresh, m.source), client.WithNode(fresh, m.destination)

	return true, cancel, nil
}

// waitOfflineOutcome waits for the source node to end its migration, and reports whether the paused guest is on the destination.
//
// A migration which failed is not taken at its word: the domain may have arrived all the same, which only the nodes can tell.
func (m *vmMigration) waitOfflineOutcome() (bool, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(m.ctx), outcomeTimeout)
	defer cancel()

	var outcome *hypervisor.VirtualMachineMigrationStatusSpec

	if err := waitResource(client.WithNode(ctx, m.source), m.c, m.name, func(status *hypervisor.VirtualMachineMigrationStatus) bool {
		if !status.TypedSpec().Phase.Terminal() {
			return false
		}

		outcome = status.TypedSpec()

		return true
	}); err != nil {
		return false, fmt.Errorf("the source node does not report how the migration ended, left as it is: %w", err)
	}

	if outcome.Phase == hypervisorhelpers.VirtualMachineMigrationPhaseCompleted {
		return true, nil
	}

	if outcome.Phase == hypervisorhelpers.VirtualMachineMigrationPhaseAborted {
		return false, nil
	}

	return m.pausedOnDestinationOnly(ctx)
}

// pausedOnDestinationOnly tells whether the domain is on the destination and no longer on the source.
func (m *vmMigration) pausedOnDestinationOnly(ctx context.Context) (bool, error) {
	observe := func(node string) (domainPresence, error) {
		return observeSettled(client.WithNode(ctx, node), func(ctx context.Context) (domainPresence, error) {
			return observeDomain(ctx, m.c, m.name)
		}, 100*time.Millisecond, claimTimeout)
	}

	onSource, err := observe(m.source)
	if err != nil {
		return false, err
	}

	onDestination, err := observe(m.destination)
	if err != nil {
		return false, err
	}

	return onDestination.present && !onSource.present, nil
}

// abortIfRunning asks the source node to abort the migration, which is not an error when none is running.
func (m *vmMigration) abortIfRunning() (bool, error) {
	if err := m.requestAbort(1); err != nil {
		if status.Code(err) != codes.FailedPrecondition {
			return false, fmt.Errorf("error aborting the migration: %w", err)
		}

		m.warnf("no migration is running on the source")

		return false, nil
	}

	m.reportf("the source node was asked to abort the migration")

	return true, nil
}

// abortRunning aborts a migration another command is running, from the source node.
func (m *vmMigration) abortRunning() error {
	running, err := m.abortIfRunning()
	if err != nil {
		return err
	}

	if !running {
		return m.cleanupInterrupted()
	}

	offline, err := m.sourceMigratesOffline()
	if err != nil {
		return err
	}

	arrived, release, err := m.checkOutcome(nil, offline)
	defer release()

	if err != nil {
		return err
	}

	if !arrived {
		m.reportf("the virtual machine stays on %s", m.source)

		return nil
	}

	power, err := m.declaredPower()
	if err != nil {
		return err
	}

	return m.complete(migrationPlan{power: power, offline: offline})
}

// sourceMigratesOffline reads whether the migration the source node runs is an offline one.
func (m *vmMigration) sourceMigratesOffline() (bool, error) {
	status, found, err := m.sourceStatus()

	return found && status.Offline, err
}

// sourceStatus returns the migration status the source node publishes, and whether it publishes one.
func (m *vmMigration) sourceStatus() (hypervisor.VirtualMachineMigrationStatusSpec, bool, error) {
	return m.sourceStatusIn(m.srcCtx)
}

func (m *vmMigration) sourceStatusIn(srcCtx context.Context) (hypervisor.VirtualMachineMigrationStatusSpec, bool, error) {
	status, err := safe.StateGetByID[*hypervisor.VirtualMachineMigrationStatus](srcCtx, m.c.State(), m.name)
	if state.IsNotFoundError(err) {
		return hypervisor.VirtualMachineMigrationStatusSpec{}, false, nil
	}

	if err != nil {
		return hypervisor.VirtualMachineMigrationStatusSpec{}, false, fmt.Errorf("error reading the migration status on the source: %w", err)
	}

	return *status.TypedSpec(), true, nil
}

func (m *vmMigration) declaredPower() (string, error) {
	body, err := readMachineConfigBody(m.srcCtx, m.c)
	if err != nil {
		return "", fmt.Errorf("error reading source configuration: %w", err)
	}

	document, err := virtualMachineDocument(body, m.name)
	if err != nil {
		return "", fmt.Errorf("source node: %w", err)
	}

	power, _, err := documentFields(document)

	return power, err
}

func documentFields(document []byte) (power, uuid string, err error) {
	var fields struct {
		PowerState string `yaml:"powerState"`
		UUID       string `yaml:"uuid"`
	}

	if err = yaml.Unmarshal(document, &fields); err != nil {
		return "", "", fmt.Errorf("error decoding the virtual machine document: %w", err)
	}

	return fields.PowerState, fields.UUID, nil
}

// waitClaimed waits for the destination to claim the domain which arrived, before the source removes the virtual machine.
func (m *vmMigration) waitClaimed() error {
	claimCtx, claimCancel := context.WithTimeout(m.dstCtx, claimTimeout)
	defer claimCancel()

	err := waitResource(claimCtx, m.c, m.name, func(spec *hypervisor.VirtualMachineDomainSpec) bool {
		return spec.Metadata().Finalizers().Has(virtualMachineControllerName)
	})
	if err != nil {
		return fmt.Errorf("error waiting for the destination to claim the virtual machine, which runs there, left as it is: %w", err)
	}

	m.reportf("claimed by the destination")

	return nil
}

// finish gives the destination the power state the source declared, ends the migration there, and waits for it.
//
// A virtual machine stopped on the source by an operator is declared running and overridden to stopped:
// it is carried over the same way, so that it stays off without its document changing.
func (m *vmMigration) finish(power string, stopped bool) error {
	declaredStopped := power == hypervisorhelpers.PowerStateStopped.String()

	if err := m.declarePower(power, stopped, declaredStopped); err != nil {
		return err
	}

	if !declaredStopped {
		// the override must not go before the domain is rendered from the new document, or the domain is stopped and started again
		if err := m.waitRendered(power); err != nil {
			return fmt.Errorf("error waiting for the destination to render the power state: %w", err)
		}
	}

	if err := m.endDestination(); err != nil {
		return err
	}

	return m.waitPower(stopped || declaredStopped)
}

// finishOffline gives the destination the power state the source declared, once the paused domain which arrived is gone from it.
//
// The document on the destination says stopped until the migration ends there, so its controller destroys the paused domain
// as soon as the override goes: a start which found it would leave it paused. A virtual machine stopped by an operator and
// declared running is stopped by force instead, which destroys the domain the same way, as nothing can ask a paused guest to power off.
func (m *vmMigration) finishOffline(power string, stopped bool) error {
	declaredStopped := power == hypervisorhelpers.PowerStateStopped.String()
	carriedStopped := stopped && !declaredStopped

	if err := m.removePausedDomain(carriedStopped); err != nil {
		return err
	}

	if !declaredStopped {
		if err := m.declarePower(power, false, false); err != nil {
			return err
		}

		if err := m.waitRendered(power); err != nil {
			return fmt.Errorf("error waiting for the destination to render the power state: %w", err)
		}
	}

	if carriedStopped {
		if err := m.endDestination(); err != nil {
			return err
		}
	}

	return m.waitPower(declaredStopped || carriedStopped)
}

// removePausedDomain makes the destination destroy the paused domain which arrived, and waits until it is gone.
func (m *vmMigration) removePausedDomain(forceStop bool) error {
	if forceStop {
		if _, err := m.c.HypervisorService().Stop(m.dstCtx, &machine.VirtualMachineStopRequest{Name: m.name, Force: true}); err != nil {
			return fmt.Errorf("error stopping on destination: %w", err)
		}
	} else if err := m.endDestination(); err != nil {
		return err
	}

	if err := waitGone[*hypervisor.VirtualMachineDomainStatus](m.dstCtx, m.c, m.name); err != nil {
		return fmt.Errorf("error waiting for the destination to remove the paused domain: %w", err)
	}

	m.reportf("the paused domain is removed from the destination")

	return nil
}

func (m *vmMigration) endDestination() error {
	if _, err := m.endMigration(m.dstCtx, nil); err != nil {
		return fmt.Errorf("error ending the migration on destination: %w", err)
	}

	return nil
}

// waitPower waits for the virtual machine to be as declared, running or stopped, on the destination.
func (m *vmMigration) waitPower(stopped bool) error {
	expected := hypervisorhelpers.VirtualMachinePowerStateRunning
	if stopped {
		expected = hypervisorhelpers.VirtualMachinePowerStateStopped
	}

	if err := waitResource(m.dstCtx, m.c, m.name, func(status *hypervisor.VirtualMachineStatus) bool {
		return status.TypedSpec().PowerState == expected && status.TypedSpec().Stage == hypervisorhelpers.VirtualMachineStageReady
	}); err != nil {
		return fmt.Errorf("error waiting for the virtual machine to be %s on the destination: %w", expected, err)
	}

	m.reportf("%s on the destination", expected)

	return nil
}

func (m *vmMigration) waitRendered(power string) error {
	return waitResource(m.dstCtx, m.c, m.name, func(domainSpec *hypervisor.VirtualMachineDomainSpec) bool {
		spec, err := safe.StateGetByID[*hypervisor.VirtualMachineSpec](m.dstCtx, m.c.State(), m.name)
		if err != nil {
			return false
		}

		override, err := safe.StateGetByID[*hypervisor.VirtualMachinePowerOverride](m.dstCtx, m.c.State(), m.name)
		if err != nil && !state.IsNotFoundError(err) {
			return false
		}

		return renderedFrom(domainSpec, spec, override, power)
	})
}

// renderedFrom tells whether the domain spec was rendered from the spec carrying the power state, and the override.
func renderedFrom(domainSpec *hypervisor.VirtualMachineDomainSpec, spec *hypervisor.VirtualMachineSpec, override *hypervisor.VirtualMachinePowerOverride, power string) bool {
	return spec.TypedSpec().PowerState == power &&
		domainSpec.TypedSpec().ObservedGeneration == hypervisor.VirtualMachineEffectiveGeneration(spec, override)
}

func (m *vmMigration) declarePower(power string, stopped, declaredStopped bool) error {
	if stopped && !declaredStopped {
		if _, err := m.c.HypervisorService().Stop(m.dstCtx, &machine.VirtualMachineStopRequest{Name: m.name}); err != nil {
			return fmt.Errorf("error stopping on destination: %w", err)
		}
	}

	if declaredStopped {
		return nil
	}

	dstBody, err := readMachineConfigBody(m.dstCtx, m.c)
	if err != nil {
		return fmt.Errorf("error reading destination configuration: %w", err)
	}

	if err = patchMachineConfig(m.dstCtx, m.c, dstBody, setVirtualMachinePower(m.name, power)); err != nil {
		return fmt.Errorf("error setting the power state on destination: %w", err)
	}

	return nil
}

func (m *vmMigration) removeFromSource() error {
	srcBody, err := readMachineConfigBody(m.srcCtx, m.c)
	if err != nil {
		return fmt.Errorf("error reading source configuration: %w", err)
	}

	// read while the source still declares the virtual machine
	copies, err := m.sourceCopies()
	if err != nil {
		return err
	}

	_, declared := declaredDocument(srcBody, m.name)

	if declared {
		if err = patchMachineConfig(m.srcCtx, m.c, srcBody, deleteVirtualMachineDocument(m.name)); err != nil {
			return fmt.Errorf("error removing from source: %w", err)
		}
	}

	if err = waitGone[*hypervisor.VirtualMachineSpec](m.srcCtx, m.c, m.name); err != nil {
		return fmt.Errorf("error waiting for the source to remove the virtual machine: %w", err)
	}

	response, err := m.endMigration(m.srcCtx, retiredVolumes(copies, false))
	if err != nil {
		return fmt.Errorf("error ending the migration on source: %w", err)
	}

	m.reportRetired(response, copies, m.source, "the previous copy of disk %s stays on %s as %s", false)

	if declared {
		m.reportf("removed from the source configuration")
	}

	return nil
}

// sourceCopies returns the disks copied to the destination: the ones the source node recorded when its migration completed,
// else the ones this command copied, else the ones the nodes say are not the same file, when an earlier command did.
func (m *vmMigration) sourceCopies() ([]diskCopy, error) {
	source, err := vmDisks(m.srcCtx, m.c, m.name)
	if err != nil {
		return nil, fmt.Errorf("error reading the disks on the source: %w", err)
	}

	recorded, err := m.recordedSourceCopies(source)
	if err != nil || len(recorded) > 0 {
		return recorded, err
	}

	if m.copies != nil {
		return m.copies, nil
	}

	destination, err := vmDisks(m.dstCtx, m.c, m.name)
	if err != nil {
		return nil, fmt.Errorf("error reading the disks on the destination: %w", err)
	}

	return copiedDisks(source, destination, m.mapping), nil
}

// recordedSourceCopies returns the copies the source node says its completed migration made, which tell a disk copied to a local
// storage pool of the same name from one both nodes share.
func (m *vmMigration) recordedSourceCopies(disks []hypervisor.VirtualMachineDiskStatusSpec) ([]diskCopy, error) {
	status, found, err := m.sourceStatus()
	if err != nil || !found {
		return nil, err
	}

	if status.Role != hypervisorhelpers.VirtualMachineMigrationRoleSource || status.Phase != hypervisorhelpers.VirtualMachineMigrationPhaseCompleted {
		return nil, nil
	}

	return recordedCopies(status.Copies, disks), nil
}

const (
	destinationReadyTimeout = 3 * time.Minute
	claimTimeout            = 30 * time.Second

	// outcomeTimeout bounds both the wait for a failed migration to show where the virtual machine runs,
	// and the steps which finish a move whose call failed.
	outcomeTimeout = 5 * time.Minute
)

// waitSingleDomain waits until the virtual machine runs on exactly one of the two nodes, and reports whether that is the destination.
//
// A domain on both, even paused, is a migration still under way: the source host carries on with it after the call failed.
func waitSingleDomain(ctx context.Context, c *client.Client, source, destination, name string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), outcomeTimeout)
	defer cancel()

	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for {
		onSource, srcErr := observeDomain(client.WithNode(ctx, source), c, name)
		onDestination, dstErr := observeDomain(client.WithNode(ctx, destination), c, name)

		if srcErr == nil && dstErr == nil {
			switch {
			case onDestination.running && !onSource.present:
				return true, nil
			case onSource.running && !onDestination.present:
				return false, nil
			}
		}

		select {
		case <-ctx.Done():
			return false, fmt.Errorf("the virtual machine does not run on exactly one of the two nodes, left as it is (source: %s, destination: %s)",
				onSource, onDestination)
		case <-ticker.C:
		}
	}
}

type domainPresence struct {
	present bool
	running bool
}

func (p domainPresence) String() string {
	switch {
	case p.running:
		return "running"
	case p.present:
		return "present, not running"
	default:
		return "absent"
	}
}

// observeDomain reads what a node observes of the domain of a virtual machine.
//
// A node publishes a domain status exactly while libvirt has the domain, paused ones included.
func observeDomain(ctx context.Context, c *client.Client, name string) (domainPresence, error) {
	status, err := safe.StateGetByID[*hypervisor.VirtualMachineDomainStatus](ctx, c.State(), name)
	if state.IsNotFoundError(err) {
		return domainPresence{}, nil
	}

	if err != nil {
		return domainPresence{}, err
	}

	if status.TypedSpec().Error != "" {
		return domainPresence{}, fmt.Errorf("domain observation unavailable: %s", status.TypedSpec().Error)
	}

	return domainPresence{
		present: true,
		running: status.TypedSpec().PowerState == hypervisorhelpers.VirtualMachinePowerStateRunning,
	}, nil
}

// observeSettled reads the domain again until its observation has no error, or the timeout passes.
//
// A node keeps publishing an errored domain status for a moment after a migration moved the domain.
func observeSettled(ctx context.Context, observe func(context.Context) (domainPresence, error), interval, timeout time.Duration) (domainPresence, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		presence, err := observe(ctx)
		if err == nil {
			return presence, nil
		}

		select {
		case <-ctx.Done():
			return domainPresence{}, err
		case <-ticker.C:
		}
	}
}

func notReadyDisks(ctx context.Context, c *client.Client, name string) string {
	disks, err := safe.StateListAll[*hypervisor.VirtualMachineDiskStatus](ctx, c.State())
	if err != nil {
		return ""
	}

	var out strings.Builder

	for disk := range disks.All() {
		if disk.TypedSpec().VirtualMachine == name && disk.TypedSpec().Error != "" {
			fmt.Fprintf(&out, "\n  disk %s: %s", disk.TypedSpec().Name, disk.TypedSpec().Error)
		}
	}

	return out.String()
}

// sameStorage checks that the destination would run the virtual machine on the very storage the source does, and returns how many pools it checked.
//
// Every storage pool the virtual machine uses, which the mapping does not send elsewhere, must be mounted at the same path on both nodes,
// and every writable disk in it must be the same file there: a destination with other storage under the pool name would provision a disk
// of its own. Two nodes read the same owner identity, which Talos stamps on every writable disk file, only for the same file.
func sameStorage(srcCtx, dstCtx context.Context, c *client.Client, name, destinationNode string, mapping storageMapping) (int, error) {
	disks, err := vmDisks(srcCtx, c, name)
	if err != nil {
		return 0, fmt.Errorf("error reading the disks on the source: %w", err)
	}

	seeds, err := vmSeeds(srcCtx, c, name)
	if err != nil {
		return 0, fmt.Errorf("error reading the cloud-init seeds on the source: %w", err)
	}

	shared := 0

	for pool := range vmPools(disks, seeds) {
		if _, mapped := mapping.destination(pool); mapped {
			continue
		}

		if err = samePoolMount(srcCtx, dstCtx, c, pool, destinationNode); err != nil {
			return 0, err
		}

		shared++
	}

	for _, disk := range disks {
		if _, mapped := mapping.destination(disk.Pool); mapped || !writable(disk) {
			continue
		}

		if err = sameDiskFile(srcCtx, dstCtx, c, &disk); err != nil {
			return 0, err
		}
	}

	return shared, nil
}

func vmPools(disks []hypervisor.VirtualMachineDiskStatusSpec, seeds []hypervisor.CloudInitStatusSpec) map[string]struct{} {
	pools := map[string]struct{}{}

	for _, disk := range disks {
		if disk.Pool != "" {
			pools[disk.Pool] = struct{}{}
		}
	}

	for _, seed := range seeds {
		if seed.Pool != "" {
			pools[seed.Pool] = struct{}{}
		}
	}

	return pools
}

func sameDiskFile(srcCtx, dstCtx context.Context, c *client.Client, spec *hypervisor.VirtualMachineDiskStatusSpec) error {
	if spec.SourcePath == "" {
		return fmt.Errorf("disk %q is not ready on the source: %s", spec.Name, spec.Error)
	}

	sourceOwner, err := diskOwner(srcCtx, c, spec.SourcePath)
	if err != nil {
		return fmt.Errorf("error reading the owner of disk %q on the source: %w", spec.Name, err)
	}

	destinationOwner, err := diskOwner(dstCtx, c, spec.SourcePath)
	if err != nil {
		return fmt.Errorf("disk %q: the destination does not see %s (storage pool %q is not shared with the source): %w",
			spec.Name, spec.SourcePath, spec.Pool, err)
	}

	if destinationOwner != sourceOwner {
		return fmt.Errorf("disk %q: the destination sees another file at %s (storage pool %q is not the same storage on both nodes)",
			spec.Name, spec.SourcePath, spec.Pool)
	}

	return nil
}

func samePoolMount(srcCtx, dstCtx context.Context, c *client.Client, pool, destinationNode string) error {
	source, err := safe.StateGetByID[*storage.StoragePoolStatus](srcCtx, c.State(), pool)
	if err != nil {
		return fmt.Errorf("error getting storage pool %q on the source: %w", pool, err)
	}

	destination, err := safe.StateGetByID[*storage.StoragePoolStatus](dstCtx, c.State(), pool)
	if err != nil {
		return missingPoolError(pool, destinationNode, err)
	}

	if destination.TypedSpec().Phase != storage.StoragePoolPhaseReady {
		return fmt.Errorf("storage pool %q is not ready on the destination: %s", pool, destination.TypedSpec().Error)
	}

	if destination.TypedSpec().TargetPath != source.TypedSpec().TargetPath {
		return fmt.Errorf("storage pool %q is mounted at %s on the destination and at %s on the source: it is not the same storage",
			pool, destination.TypedSpec().TargetPath, source.TypedSpec().TargetPath)
	}

	return nil
}

// missingPoolError says what to do about a storage pool the destination does not have, and keeps any other error as it is.
func missingPoolError(pool, destinationNode string, err error) error {
	if state.IsNotFoundError(err) {
		return fmt.Errorf("storage pool %q does not exist on %s: give the pool to copy its disks to with --target-storage %s:<pool>", pool, destinationNode, pool)
	}

	return fmt.Errorf("error getting storage pool %q on the destination: %w", pool, err)
}

func diskOwner(ctx context.Context, c *client.Client, path string) (string, error) {
	stream, err := c.LS(ctx, &machine.ListRequest{
		Root:         filepath.Dir(path),
		Types:        []machine.ListRequest_Type{machine.ListRequest_REGULAR},
		ReportXattrs: true,
	})
	if err != nil {
		return "", err
	}

	for {
		info, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return "", fmt.Errorf("%s does not exist", path)
		}

		if err != nil {
			return "", err
		}

		if info.GetName() != path {
			continue
		}

		if info.GetError() != "" {
			return "", errors.New(info.GetError())
		}

		for _, xattr := range info.GetXattrs() {
			if xattr.GetName() == diskOwnerAttribute && len(xattr.GetData()) > 0 {
				return string(xattr.GetData()), nil
			}
		}

		return "", fmt.Errorf("%s carries no owner identity", path)
	}
}

// checkReady checks what the destination provisioned once it is ready, as it claims an arriving domain only if it is the one it would start itself.
//
// The disks to copy must have the size and the format of the ones on the source, and the definition the destination renders must be
// the one the source runs, but for the paths of the disks and the seed which are in another storage pool there.
func (m *vmMigration) checkReady(planned []diskCopy) error {
	sourceDisks, err := vmDisks(m.srcCtx, m.c, m.name)
	if err != nil {
		return fmt.Errorf("error reading the disks on the source: %w", err)
	}

	destinationDisks, err := vmDisks(m.dstCtx, m.c, m.name)
	if err != nil {
		return fmt.Errorf("error reading the disks on the destination: %w", err)
	}

	sourceSeeds, err := vmSeeds(m.srcCtx, m.c, m.name)
	if err != nil {
		return fmt.Errorf("error reading the cloud-init seeds on the source: %w", err)
	}

	destinationSeeds, err := vmSeeds(m.dstCtx, m.c, m.name)
	if err != nil {
		return fmt.Errorf("error reading the cloud-init seeds on the destination: %w", err)
	}

	if m.copies, err = provisionedCopies(planned, destinationDisks); err != nil {
		return err
	}

	source, err := safe.StateGetByID[*hypervisor.VirtualMachineDomainSpec](m.srcCtx, m.c.State(), m.name)
	if err != nil {
		return fmt.Errorf("error reading the definition on the source: %w", err)
	}

	destination, err := safe.StateGetByID[*hypervisor.VirtualMachineDomainSpec](m.dstCtx, m.c.State(), m.name)
	if err != nil {
		return fmt.Errorf("error reading the definition on the destination: %w", err)
	}

	pairs := pathPairs(sourceDisks, destinationDisks, sourceSeeds, destinationSeeds, m.mapping)

	if difference := definitionDifference(source.TypedSpec().DomainXML, destination.TypedSpec().DomainXML, pairs); difference != "" {
		return fmt.Errorf("the destination renders another definition of the virtual machine than the source, so it would not take it over: %s", difference)
	}

	if !m.mapping.empty() {
		m.destinationXML = destination.TypedSpec().DomainXML
	}

	return nil
}

func firstDifference(source, destination string) string {
	a, b := strings.Split(source, "\n"), strings.Split(destination, "\n")

	for i := range max(len(a), len(b)) {
		var x, y string

		if i < len(a) {
			x = strings.TrimSpace(a[i])
		}

		if i < len(b) {
			y = strings.TrimSpace(b[i])
		}

		if x != y {
			return fmt.Sprintf("source %q, destination %q", x, y)
		}
	}

	return "no line differs"
}

const (
	virtualMachineControllerName = "hypervisor.VirtualMachineController"
	diskOwnerAttribute           = "user.talos.image-owner"
)

func readMachineConfigBody(ctx context.Context, c *client.Client) ([]byte, error) {
	mc, err := c.State().Get(ctx, resource.NewMetadata(config.NamespaceName, config.MachineConfigType, config.ActiveID, resource.VersionUndefined))
	if err != nil {
		return nil, err
	}

	return extractMachineConfigBody(mc)
}

func virtualMachineDocument(body []byte, name string) ([]byte, error) {
	decoder := yaml.NewDecoder(bytes.NewReader(body))

	for {
		var document map[string]any

		if err := decoder.Decode(&document); err != nil {
			if errors.Is(err, io.EOF) {
				return nil, fmt.Errorf("virtual machine %q is not declared", name)
			}

			return nil, err
		}

		if document["kind"] == "VirtualMachineConfig" && document["name"] == name {
			return yaml.Marshal(document)
		}
	}
}

func setVirtualMachinePower(name, power string) []byte {
	return fmt.Appendf(nil, "apiVersion: v1alpha1\nkind: VirtualMachineConfig\nname: %s\npowerState: %s\n", name, power)
}

func deleteVirtualMachineDocument(name string) []byte {
	return fmt.Appendf(nil, "apiVersion: v1alpha1\nkind: VirtualMachineConfig\nname: %s\n$patch: delete\n", name)
}

func patchMachineConfig(ctx context.Context, c *client.Client, body, patch []byte) error {
	loaded, err := configpatcher.LoadPatch(patch)
	if err != nil {
		return err
	}

	cfg, err := configpatcher.Apply(configpatcher.WithBytes(body), []configpatcher.Patch{loaded})
	if err != nil {
		return err
	}

	patched, err := cfg.Bytes()
	if err != nil {
		return err
	}

	_, err = c.ApplyConfiguration(ctx, &machine.ApplyConfigurationRequest{
		Data: patched,
		Mode: machine.ApplyConfigurationRequest_NO_REBOOT,
	})

	return err
}

func waitGone[T meta.ResourceWithRD](ctx context.Context, c *client.Client, name string) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		_, err := safe.StateGetByID[T](ctx, c.State(), name)
		if state.IsNotFoundError(err) {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func waitResource[T meta.ResourceWithRD](ctx context.Context, c *client.Client, name string, ready func(T) bool) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		res, err := safe.StateGetByID[T](ctx, c.State(), name)
		if err == nil && ready(res) {
			return nil
		}

		select {
		case <-ctx.Done():
			if err != nil && !state.IsNotFoundError(err) {
				return fmt.Errorf("%w (last read: %w)", ctx.Err(), err)
			}

			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func init() {
	flags := hypervisorMigrateCmd.Flags()

	flags.StringVar(&hypervisorMigrateCmdFlags.to, "to", "", "node to move the virtual machine to, by name or address")
	flags.BoolVar(&hypervisorMigrateCmdFlags.restart, "restart", false, "power the guest off and start it again on the destination, instead of moving it live")
	flags.BoolVar(&hypervisorMigrateCmdFlags.allowUnsafeDiskCache, "allow-unsafe-disk-cache", false,
		"let libvirt migrate disks it does not consider safe to share (cache mode)")
	flags.DurationVar(&hypervisorMigrateCmdFlags.timeout, "timeout", 10*time.Minute,
		"time allowed for the whole command, the copy of the disks included (when not given, extended for each GiB of disk to copy)")
	flags.StringArrayVar(&hypervisorMigrateCmdFlags.targetStorage, "target-storage", nil,
		"storage pool of the destination to copy the disks to: a pool for every pool of the virtual machine, "+
			"or source-pool:destination-pool. Can be repeated. A pool which is not given is the same storage on both nodes")
	flags.UintVar(&hypervisorMigrateCmdFlags.bwlimit, "bwlimit", 0, "limit the bandwidth of a live move, in MiB/s (0: no limit)")
	flags.DurationVar(&hypervisorMigrateCmdFlags.maxDowntime, "max-downtime", 0,
		"longest the guest may be paused at the end of a live move, such as 100ms (0: libvirt's default)")
	flags.DurationVar(&hypervisorMigrateCmdFlags.progressTimeout, "progress-timeout", 0,
		"abort a live move when nothing is transferred for this long (0: 150s)")
	flags.DurationVar(&hypervisorMigrateCmdFlags.completionTimeout, "completion-timeout", 0,
		"abort a live move which lasts longer than this (0: 150s per GiB of data to transfer)")
	flags.Var(hypervisorMigrateCmdFlags.progress, "progress", fmt.Sprintf("output mode for the progress of the move. Values: %v", hypervisorMigrateCmdFlags.progress.Options()))
	flags.BoolVar(&hypervisorMigrateCmdFlags.dryRun, "dry-run", false, "run the checks, change nothing")
	flags.BoolVar(&hypervisorMigrateCmdFlags.abort, "abort", false,
		"abort the live move another command is running: give the source node with --nodes")

	hypervisorCmd.AddCommand(hypervisorMigrateCmd)
}
