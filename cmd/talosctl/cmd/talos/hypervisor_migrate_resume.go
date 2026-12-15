// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package talos

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/cosi-project/runtime/pkg/state"

	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
)

// nodeFacts is what a node says of a virtual machine.
type nodeFacts struct {
	declared bool
	// power and uuid are what the document declares
	power, uuid string
	domain      domainPresence
	// claimed says the controller of the node owns the domain
	claimed bool
	// domainUUID is the UUID of the domain the node renders
	domainUUID string
	// migrated says the node holds the migrated override: the guest left it for good
	migrated bool
	// incoming says the node holds the incoming override: it was never told the end of a move
	incoming bool
	// offlineArrived says the node completed an offline migration into this domain, which stays paused
	offlineArrived bool
}

func (f nodeFacts) String() string {
	if !f.declared {
		return fmt.Sprintf("not declared, domain %s", f.domain)
	}

	parts := []string{fmt.Sprintf("declared %s", f.power), "domain " + f.domain.String()}

	if f.claimed {
		parts = append(parts, "claimed")
	}

	if f.migrated {
		parts = append(parts, "migrated override")
	}

	if f.uuid != "" {
		parts = append(parts, "uuid "+f.uuid)
	}

	return strings.Join(parts, ", ")
}

type moveState int

const (
	// the move never completed, the guest is on the source.
	moveInterrupted moveState = iota + 1
	// the guest left the source and runs on the destination.
	moveArrived
	// the guest left the source, and the destination restarted since.
	moveArrivedRestarted
	// the paused domain of an offline move left the source and is on the destination.
	moveArrivedPaused
)

func uuidMatches(source, destination nodeFacts) bool {
	if destination.uuid == "" {
		return false
	}

	if source.domainUUID != "" {
		return destination.uuid == source.domainUUID
	}

	// without a domain to compare with, only the override says the guest was this one
	return source.migrated
}

// classifyMove recognizes what an interrupted move left from what both nodes say, and refuses anything else.
func classifyMove(source, destination nodeFacts) (moveState, error) {
	switch {
	case source.domain.present && destination.domain.present:
		return 0, refusal("both nodes have a domain for the virtual machine: it may be running twice or be moving still, and nothing was changed",
			source, destination)
	case guestArrived(source, destination):
		return moveArrived, nil
	case pausedArrived(source, destination):
		return moveArrivedPaused, nil
	case arrivedThenRestarted(source, destination):
		return moveArrivedRestarted, nil
	case moveNeverCompleted(source, destination):
		return moveInterrupted, nil
	default:
		return 0, refusal("the virtual machine is already declared on the destination, and it is not the leftover of a move", source, destination)
	}
}

func refusal(why string, source, destination nodeFacts) error {
	return fmt.Errorf("%s\n  found on the source: %s\n  found on the destination: %s", why, source, destination)
}

func guestArrived(source, destination nodeFacts) bool {
	return destination.domain.running && destination.claimed && !source.domain.present && movedDocument(source, destination)
}

// pausedArrived tells that the domain of an offline move is on the destination: only the destination which completed an offline
// migration says so, as a domain which arrives live is paused for a moment too.
func pausedArrived(source, destination nodeFacts) bool {
	return destination.offlineArrived && destination.incoming && destination.domain.present && !destination.domain.running &&
		destination.claimed && !source.domain.present && movedDocument(source, destination)
}

func arrivedThenRestarted(source, destination nodeFacts) bool {
	return source.migrated && !source.domain.present && documentOnly(source, destination)
}

func moveNeverCompleted(source, destination nodeFacts) bool {
	return source.domain.running && documentOnly(source, destination)
}

func documentOnly(source, destination nodeFacts) bool {
	return !destination.domain.present && movedDocument(source, destination)
}

// movedDocument tells whether the destination declares the virtual machine the way a move writes it,
// so that another virtual machine of the same name is never taken for it.
func movedDocument(source, destination nodeFacts) bool {
	return destination.power == hypervisorhelpers.PowerStateStopped.String() && uuidMatches(source, destination)
}

func sourceRemoved(destination nodeFacts) bool {
	arrived := destination.domain.running || (destination.offlineArrived && destination.domain.present)

	return destination.incoming && arrived && destination.claimed &&
		destination.power == hypervisorhelpers.PowerStateStopped.String() &&
		destination.uuid != "" && destination.uuid == destination.domainUUID
}

func (m *vmMigration) facts(ctx context.Context, document []byte) (nodeFacts, error) {
	var facts nodeFacts

	if document != nil {
		var err error

		facts.declared = true

		if facts.power, facts.uuid, err = documentFields(document); err != nil {
			return facts, err
		}
	}

	return facts, m.observeFacts(ctx, &facts)
}

func (m *vmMigration) observeFacts(ctx context.Context, facts *nodeFacts) error {
	var err error

	observe := func(ctx context.Context) (domainPresence, error) { return observeDomain(ctx, m.c, m.name) }

	if facts.domain, err = observeSettled(ctx, observe, 100*time.Millisecond, claimTimeout); err != nil {
		return fmt.Errorf("error observing the domain of %q: %w", m.name, err)
	}

	spec, err := safe.StateGetByID[*hypervisor.VirtualMachineDomainSpec](ctx, m.c.State(), m.name)
	if err != nil && !state.IsNotFoundError(err) {
		return fmt.Errorf("error reading the definition of %q: %w", m.name, err)
	}

	if err == nil {
		facts.domainUUID = spec.TypedSpec().UUID
		facts.claimed = spec.Metadata().Finalizers().Has(virtualMachineControllerName)
	}

	if facts.offlineArrived, err = m.offlineCompleted(ctx); err != nil {
		return err
	}

	override, err := safe.StateGetByID[*hypervisor.VirtualMachinePowerOverride](ctx, m.c.State(), m.name)
	if err != nil && !state.IsNotFoundError(err) {
		return fmt.Errorf("error reading the power override of %q: %w", m.name, err)
	}

	if err == nil {
		facts.migrated = override.TypedSpec().PowerState == hypervisorhelpers.PowerStateMigrated.String()
		facts.incoming = override.TypedSpec().PowerState == hypervisorhelpers.PowerStateIncoming.String()
	}

	return nil
}

// offlineCompleted tells whether the node completed an offline migration.
func (m *vmMigration) offlineCompleted(ctx context.Context) (bool, error) {
	migration, err := safe.StateGetByID[*hypervisor.VirtualMachineMigrationStatus](ctx, m.c.State(), m.name)
	if state.IsNotFoundError(err) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("error reading the migration status of %q: %w", m.name, err)
	}

	return migration.TypedSpec().Offline && migration.TypedSpec().Phase == hypervisorhelpers.VirtualMachineMigrationPhaseCompleted, nil
}

func (m *vmMigration) classify(source, destination []byte) (moveState, string, error) {
	sourceFacts, err := m.facts(m.srcCtx, source)
	if err != nil {
		return 0, "", fmt.Errorf("source node: %w", err)
	}

	destinationFacts, err := m.facts(m.dstCtx, destination)
	if err != nil {
		return 0, "", fmt.Errorf("destination node: %w", err)
	}

	moved, err := classifyMove(sourceFacts, destinationFacts)

	return moved, sourceFacts.power, err
}

// resume deals with a destination which declares the virtual machine already.
//
// The leftover of a move which never completed is withdrawn, and the move goes on afresh;
// a guest which already moved is a move to finish, which the returned plan says.
func (m *vmMigration) resume(source, destination []byte) (migrationPlan, error) {
	moved, power, err := m.classify(source, destination)
	if err != nil {
		return migrationPlan{}, fmt.Errorf("virtual machine %q: %w", m.name, err)
	}

	return m.resumeFrom(moved, power)
}

func (m *vmMigration) resumeFrom(moved moveState, power string) (migrationPlan, error) {
	switch moved {
	case moveArrivedRestarted:
		m.warnf("the guest moved and the destination restarted since: it is started again there")

		return migrationPlan{power: power, guestMoved: true}, nil
	case moveArrived:
		m.warnf("the guest already moved to the destination: finishing the move")

		return migrationPlan{power: power, guestMoved: true}, nil
	case moveArrivedPaused:
		m.warnf("the paused guest already moved to the destination: finishing the move")

		return migrationPlan{power: power, guestMoved: true, offline: true}, nil
	case moveInterrupted:
		if m.flags.dryRun {
			m.warnf("an earlier move was interrupted, the destination holds a leftover: a run would withdraw it")

			return migrationPlan{}, nil
		}

		m.warnf("an earlier move was interrupted, the destination holds a leftover: withdrawing it")

		return migrationPlan{}, m.abort(nil)
	default:
		return migrationPlan{}, fmt.Errorf("unknown state of the move %d", moved)
	}
}

// resumeSourceRemoved deals with a source which does not declare the virtual machine.
//
// A destination which holds the guest as incoming means an earlier move died after the source removed it: that move
// is finished. Anything else is the refusal given.
func (m *vmMigration) resumeSourceRemoved(refused error) (migrationPlan, error) {
	dstBody, err := readMachineConfigBody(m.dstCtx, m.c)
	if err != nil {
		return migrationPlan{}, fmt.Errorf("error reading destination configuration: %w", err)
	}

	destination, found := declaredDocument(dstBody, m.name)
	if !found {
		return migrationPlan{}, refused
	}

	facts, err := m.facts(m.dstCtx, destination)
	if err != nil {
		return migrationPlan{}, fmt.Errorf("destination node: %w", err)
	}

	if !sourceRemoved(facts) {
		return migrationPlan{}, refused
	}

	m.warnf("the source already removed the virtual machine, and its guest runs on the destination: finishing the move")

	return migrationPlan{power: hypervisorhelpers.PowerStateRunning.String(), guestMoved: true, offline: facts.offlineArrived}, nil
}

func (m *vmMigration) cleanupInterrupted() error {
	srcBody, err := readMachineConfigBody(m.srcCtx, m.c)
	if err != nil {
		return fmt.Errorf("error reading source configuration: %w", err)
	}

	dstBody, err := readMachineConfigBody(m.dstCtx, m.c)
	if err != nil {
		return fmt.Errorf("error reading destination configuration: %w", err)
	}

	source, found := declaredDocument(srcBody, m.name)
	if !found {
		plan, err := m.resumeSourceRemoved(nil)
		if err != nil {
			return err
		}

		if plan.guestMoved {
			return m.complete(plan)
		}

		m.reportf("nothing to settle: the virtual machine is not declared on %s", m.source)

		return nil
	}

	destination, found := declaredDocument(dstBody, m.name)
	if !found {
		m.reportf("nothing to settle: the virtual machine stays on %s, and %s declares nothing", m.source, m.destination)

		return nil
	}

	plan, err := m.resume(source, destination)
	if err != nil || !plan.guestMoved {
		return err
	}

	return m.complete(plan)
}

func declaredDocument(body []byte, name string) ([]byte, bool) {
	document, err := virtualMachineDocument(body, name)

	return document, err == nil
}
