// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisor_test

import (
	"net/netip"
	"os"
	"path/filepath"
	"time"

	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/google/uuid"
	"github.com/opencontainers/go-digest"

	"github.com/siderolabs/talos/internal/app/machined/pkg/controllers/ctest"
	hypervisorctrl "github.com/siderolabs/talos/internal/app/machined/pkg/controllers/hypervisor"
	libvirtdomain "github.com/siderolabs/talos/internal/pkg/libvirt/domain"
	"github.com/siderolabs/talos/internal/pkg/libvirt/migrated"
	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
)

const migratingXML = `<domain><name>vm</name><vcpu>1</vcpu></domain>`

// arrive puts a running transient domain on this host, as a migration does.
func (s *VirtualMachineDomainSuite) arrive(name, text string, adoptable bool) libvirtdomain.Domain {
	s.T().Helper()

	domain := libvirtdomain.Domain{Name: name, UUID: libvirtdomain.UUID(uuid.MustParse(machineUUID), name)}

	s.client.mu.Lock()
	defer s.client.mu.Unlock()

	s.client.domains[name] = domain
	s.client.texts[name] = text
	s.client.adoptable[name] = adoptable

	return domain
}

// arrivePaused puts a paused transient domain on this host, as an offline migration does.
func (s *VirtualMachineDomainSuite) arrivePaused(name, text string, adoptable bool) libvirtdomain.Domain {
	s.T().Helper()

	domain := s.arrive(name, text, adoptable)

	s.client.mu.Lock()
	defer s.client.mu.Unlock()

	if s.client.paused == nil {
		s.client.paused = map[string]bool{}
	}

	s.client.paused[name] = true

	return domain
}

func (s *VirtualMachineDomainSuite) assertStartedOnce() {
	s.T().Helper()

	s.client.mu.Lock()
	defer s.client.mu.Unlock()

	s.Require().Equal(1, s.client.starts[diskStatusVM])
}

func (s *VirtualMachineDomainSuite) assertNoStarts() {
	s.T().Helper()

	s.client.mu.Lock()
	defer s.client.mu.Unlock()

	s.Require().Zero(s.client.starts[diskStatusVM])
}

func (s *VirtualMachineDomainSuite) TestIncomingHoldsDisksAndSeedAndNeverStarts() {
	path := filepath.Join(s.T().TempDir(), seedPool)
	s.Require().NoError(os.Mkdir(path, 0o700))

	seedName := "cloud-init-test.iso"
	seedPath := s.newPoolSeedFile(path, seedName, "seed-content")
	pool := s.newSeedPool(path)
	seed := hypervisor.NewCloudInitStatus(hypervisor.NamespaceName, "vm@seed")
	seed.TypedSpec().VirtualMachine = diskStatusVM
	seed.TypedSpec().Pool = seedPool
	seed.TypedSpec().Name = seedName
	seed.TypedSpec().Path = path
	seed.TypedSpec().VolumeID = pool.TypedSpec().VolumeID
	seed.TypedSpec().Digest = digest.FromString("seed-content").String()
	seed.TypedSpec().SizeBytes = uint64(len("seed-content"))
	seed.TypedSpec().InputDigest = "sha256:input"
	seed.TypedSpec().Phase = hypervisor.CloudInitPhaseReady
	s.Create(seed)

	disk := s.newDiskStatus("vm/install@aaaaaaaaaaaa")

	spec := newDomainSpec(diskStatusVM)
	spec.TypedSpec().PowerState = hypervisorhelpers.PowerStateIncoming.String()
	spec.TypedSpec().Disks = []string{disk.Metadata().ID()}
	spec.TypedSpec().CloudInit = seed.Metadata().ID()
	spec.TypedSpec().DomainXML = `<domain><name>vm</name><devices><disk type="file" device="cdrom"><source file="` + seedPath +
		`"/><target dev="hdz" bus="ide"/><readonly/></disk></devices></domain>`
	s.Create(spec)
	s.start()

	s.assertDiskHeld(disk.Metadata().ID(), true)
	s.assertSeedHeld(seed.Metadata().ID(), true)
	s.assertNeverStarted()
	s.assertNoStarts()
	s.assertFinalizer(diskStatusVM, false)

	// the holds go with the definition, as for any other virtual machine
	ready, err := s.State().Teardown(s.Ctx(), spec.Metadata())
	s.Require().NoError(err)
	s.Require().True(ready, "an incoming virtual machine has no domain, hence no claim to wait for")
	s.assertDiskHeld(disk.Metadata().ID(), false)
	s.assertSeedHeld(seed.Metadata().ID(), false)
}

func (s *VirtualMachineDomainSuite) TestIncomingClaimsAnAdoptableArrivingDomain() {
	spec := newDomainSpec(diskStatusVM)
	spec.TypedSpec().PowerState = hypervisorhelpers.PowerStateIncoming.String()
	spec.TypedSpec().DomainXML = migratingXML
	s.Create(spec)
	s.start()

	s.assertFinalizer(diskStatusVM, false)
	s.assertNoStarts()

	domain := s.arrive(diskStatusVM, migratingXML, true)

	// touch the spec the way the migration RPC does when it updates the override
	ctest.UpdateWithConflicts(s, spec, func(res *hypervisor.VirtualMachineDomainSpec) error {
		res.TypedSpec().StopRequest = "arrived"

		return nil
	})
	s.assertFinalizer(diskStatusVM, true)

	// once the override goes, the start path finds the domain running and leaves it alone
	ctest.UpdateWithConflicts(s, spec, func(res *hypervisor.VirtualMachineDomainSpec) error {
		res.TypedSpec().PowerState = hypervisorhelpers.PowerStateRunning.String()

		return nil
	})
	s.Require().Never(func() bool {
		s.client.mu.Lock()
		defer s.client.mu.Unlock()

		return s.client.starts[diskStatusVM] != 0 || s.client.domains[diskStatusVM] != domain
	}, 200*time.Millisecond, 10*time.Millisecond)
	s.assertFinalizer(diskStatusVM, true)
}

func (s *VirtualMachineDomainSuite) TestIncomingLeavesANonAdoptableDomainUnclaimed() {
	domain := s.arrive(diskStatusVM, "some other definition", false)

	spec := newDomainSpec(diskStatusVM)
	spec.TypedSpec().PowerState = hypervisorhelpers.PowerStateIncoming.String()
	spec.TypedSpec().DomainXML = migratingXML
	s.Create(spec)
	s.start()

	adoptions := func(count int) func() bool {
		return func() bool {
			s.client.mu.Lock()
			defer s.client.mu.Unlock()

			return s.client.adoptions[diskStatusVM] >= count
		}
	}

	s.Require().Eventually(adoptions(1), 5*time.Second, 10*time.Millisecond, "the arriving domain must have been looked at")

	// a second reconcile starts after the first one ended, so the first one claimed nothing
	ctest.UpdateWithConflicts(s, spec, func(res *hypervisor.VirtualMachineDomainSpec) error {
		res.TypedSpec().StopRequest = "again"

		return nil
	})

	s.Require().Eventually(adoptions(2), 5*time.Second, 10*time.Millisecond, "the arriving domain must have been looked at again")

	current, err := safe.StateGetByID[*hypervisor.VirtualMachineDomainSpec](s.Ctx(), s.State(), diskStatusVM)
	s.Require().NoError(err)
	s.False(current.Metadata().Finalizers().Has("hypervisor.VirtualMachineController"))

	select {
	case <-s.client.attemptedRemove:
		s.FailNow("controller attempted to remove a domain it did not claim")
	default:
	}

	s.client.mu.Lock()
	defer s.client.mu.Unlock()

	s.Require().Equal(domain, s.client.domains[diskStatusVM], "the domain is left running")
	s.Require().Equal("some other definition", s.client.texts[diskStatusVM])
	s.Require().Zero(s.client.starts[diskStatusVM])
	s.Require().Zero(s.client.shutdowns[diskStatusVM])
}

func (s *VirtualMachineDomainSuite) TestMigratedLeavesAPresentDomainAloneAndReleasesOnceGone() {
	s.start()

	disk := s.newDiskStatus("vm/install@aaaaaaaaaaaa")

	spec := newDomainSpec(diskStatusVM)
	spec.TypedSpec().DomainXML = migratingXML
	spec.TypedSpec().PowerState = hypervisorhelpers.PowerStateRunning.String()
	spec.TypedSpec().Disks = []string{disk.Metadata().ID()}
	s.Create(spec)

	s.assertDomain(diskStatusVM, migratingXML, true)
	s.assertDiskHeld(disk.Metadata().ID(), true)
	s.assertFinalizer(diskStatusVM, true)
	s.assertStartedOnce()

	ctest.UpdateWithConflicts(s, spec, func(res *hypervisor.VirtualMachineDomainSpec) error {
		res.TypedSpec().PowerState = hypervisorhelpers.PowerStateMigrated.String()

		return nil
	})

	// a definition change does not restart or stop the domain while it is migrating
	ctest.UpdateWithConflicts(s, spec, func(res *hypervisor.VirtualMachineDomainSpec) error {
		res.TypedSpec().DomainXML = `<domain><name>vm</name><vcpu>2</vcpu></domain>`

		return nil
	})

	s.Require().Never(func() bool {
		s.client.mu.Lock()
		defer s.client.mu.Unlock()

		_, present := s.client.domains[diskStatusVM]

		return !present || s.client.starts[diskStatusVM] != 1 || s.client.shutdowns[diskStatusVM] != 0
	}, 300*time.Millisecond, 10*time.Millisecond)
	s.assertDiskHeld(disk.Metadata().ID(), true)
	s.assertFinalizer(diskStatusVM, true)

	select {
	case <-s.client.attemptedRemove:
		s.FailNow("controller removed a migrating domain")
	default:
	}

	// the migration completes: the domain is gone from this host
	s.client.powerOff(diskStatusVM)
	ctest.UpdateWithConflicts(s, spec, func(res *hypervisor.VirtualMachineDomainSpec) error {
		res.TypedSpec().StopRequest = "gone"

		return nil
	})

	s.assertDiskHeld(disk.Metadata().ID(), false)
	s.assertFinalizer(diskStatusVM, false)
	s.assertStartedOnce()
}

// A virtual machine which was migrated away is not started again while its mark is there, whatever its power state says.
func (s *VirtualMachineDomainSuite) TestAMarkHoldsBackTheStartOfAMigratedVirtualMachine() {
	directory := s.T().TempDir()
	s.Require().NoError(migrated.Write(directory, diskStatusVM, migrated.Marker{Peer: netip.MustParseAddr("192.0.2.2"), At: time.Now()}))
	s.Require().NoError(s.Runtime().RegisterController(&hypervisorctrl.VirtualMachineController{Open: s.client.open, MigratedDirectory: directory}))

	spec := newDomainSpec(diskStatusVM)
	spec.TypedSpec().PowerState = hypervisorhelpers.PowerStateRunning.String()
	spec.TypedSpec().DomainXML = migratingXML
	s.Create(spec)

	s.assertNeverStarted()
	s.assertNoStarts()

	s.Require().NoError(migrated.Remove(directory, diskStatusVM))

	ctest.UpdateWithConflicts(s, spec, func(res *hypervisor.VirtualMachineDomainSpec) error {
		res.TypedSpec().StopRequest = "started by the operator"

		return nil
	})
	s.assertDomain(diskStatusVM, migratingXML, true)
}

// The domain an offline migration creates on the source is not claimed: the controller leaves it alone, and has nothing to release once it is gone.
func (s *VirtualMachineDomainSuite) TestMigratedLeavesAPausedDomainItDidNotClaimAlone() {
	spec := newDomainSpec(diskStatusVM)
	spec.TypedSpec().DomainXML = migratingXML
	spec.TypedSpec().PowerState = hypervisorhelpers.PowerStateMigrated.String()
	s.Create(spec)

	domain := s.arrivePaused(diskStatusVM, migratingXML, true)

	s.start()

	for _, stopRequest := range []string{"again", "and again"} {
		ctest.UpdateWithConflicts(s, spec, func(res *hypervisor.VirtualMachineDomainSpec) error {
			res.TypedSpec().StopRequest = stopRequest

			return nil
		})
	}

	s.Require().Never(func() bool {
		s.client.mu.Lock()
		defer s.client.mu.Unlock()

		return s.client.domains[diskStatusVM] != domain || s.client.starts[diskStatusVM] != 0 || s.client.shutdowns[diskStatusVM] != 0
	}, 300*time.Millisecond, 10*time.Millisecond)

	select {
	case <-s.client.attemptedRemove:
		s.FailNow("controller removed a paused domain which migrates")
	default:
	}

	s.assertFinalizer(diskStatusVM, false)

	// the migration completes: the domain is gone from this host
	s.client.powerOff(diskStatusVM)
	ctest.UpdateWithConflicts(s, spec, func(res *hypervisor.VirtualMachineDomainSpec) error {
		res.TypedSpec().StopRequest = "gone"

		return nil
	})

	s.assertDomain(diskStatusVM, "", false)
	s.assertNoStarts()
}

// The destination of an offline migration claims the paused domain which arrived, and destroys it once the document says stopped and the override is gone.
func (s *VirtualMachineDomainSuite) TestIncomingClaimsAPausedDomainAndStoppedRemovesIt() {
	spec := newDomainSpec(diskStatusVM)
	spec.TypedSpec().PowerState = hypervisorhelpers.PowerStateIncoming.String()
	spec.TypedSpec().DomainXML = migratingXML
	s.Create(spec)
	s.start()

	s.arrivePaused(diskStatusVM, migratingXML, true)

	ctest.UpdateWithConflicts(s, spec, func(res *hypervisor.VirtualMachineDomainSpec) error {
		res.TypedSpec().StopRequest = "arrived"

		return nil
	})
	s.assertFinalizer(diskStatusVM, true)
	s.assertDomain(diskStatusVM, migratingXML, true)

	// the override went, and the document says stopped
	ctest.UpdateWithConflicts(s, spec, func(res *hypervisor.VirtualMachineDomainSpec) error {
		res.TypedSpec().PowerState = hypervisorhelpers.PowerStateStopped.String()
		res.TypedSpec().StopRequest = ""

		return nil
	})

	s.assertDomain(diskStatusVM, "", false)
	s.assertFinalizer(diskStatusVM, false)
	s.assertNoStarts()
}
