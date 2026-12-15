// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package domain_test

import (
	"strings"
	"testing"

	libvirt "github.com/digitalocean/go-libvirt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	libvirtdomain "github.com/siderolabs/talos/internal/pkg/libvirt/domain"
)

const (
	liveMetadata = `<talos:definition xmlns:talos="https://talos.dev/libvirt/domain" configuration="oldconf">oldfull</talos:definition>`

	// liveDisks are the disks of a domain as libvirt reports it: a disk in the pool which moves, a disk which stays, a seed in the pool which moves.
	liveDisks = `<disk type='file' device='disk'><driver name='qemu' type='raw'/><source file='/var/mnt/pool1/first__root.raw' index='2'/><target dev='vda' bus='virtio'/></disk>` +
		`<disk type='file' device='disk'><driver name='qemu' type='raw'/><source file='/var/mnt/shared/first__data.raw' index='3'/><target dev='vdb' bus='virtio'/></disk>` +
		`<disk type='file' device='cdrom'><driver name='qemu' type='raw'/><source file='/var/mnt/pool1/cloud-init-abc.iso' index='4'/><target dev='sda' bus='sata'/><readonly/></disk>`

	// destinationDisks are the same disks as the destination renders them.
	destinationDisks = `<disk type="file" device="disk"><source file="/var/mnt/local/first__root.raw"></source><target dev="vda" bus="virtio"></target></disk>` +
		`<disk type="file" device="disk"><source file="/var/mnt/shared/first__data.raw"></source><target dev="vdb" bus="virtio"></target></disk>` +
		`<disk type="file" device="cdrom"><source file="/var/mnt/local/cloud-init-abc.iso"></source><target dev="sda" bus="sata"></target><readonly></readonly></disk>`

	disksURI = "unix:///run/libvirt/migration/first/nbd.sock"
)

func domainXML(metadata, disks string) string {
	return `<domain type='kvm'><name>first</name><metadata>` + metadata + `</metadata><devices>` + disks + `</devices></domain>`
}

func migratingRecord(disks string) domainRecord {
	record := ownedRecord()
	record.xml = domainXML(liveMetadata, disks)

	return record
}

// migrateTo migrates the record to the destination rendering disks, and returns what the daemon was asked.
func migrateTo(t *testing.T, record domainRecord, options libvirtdomain.MigrateOptions) (*domainWireFixture, error) {
	t.Helper()

	client, finished, served := openDomainFixture(t, record)

	options.DestinationURI = "qemu+tcp://192.0.2.2:16509/system"
	options.MigrationURI = "tcp://192.0.2.2"

	err := client.Migrate(record.identity, options)

	client.Close()
	require.NoError(t, <-served)

	return <-finished, err
}

// destinationFor returns the definition the guest arrives with: the one libvirt reports, but for the paths and the digests.
func destinationFor(t *testing.T, destinationXML string, replacements ...string) string {
	t.Helper()

	record := ownedRecord()
	_, digests, err := libvirtdomain.DomainDefinition(record.identity, destinationXML)
	require.NoError(t, err)

	edited := strings.NewReplacer(replacements...).Replace(domainXML(liveMetadata, liveDisks))

	return strings.Replace(edited, liveMetadata,
		`<talos:definition xmlns:talos="https://talos.dev/libvirt/domain" configuration="`+digests.Configuration+`">`+digests.Full+`</talos:definition>`, 1)
}

func TestMigrateCopiesTheDisksWhichChangePath(t *testing.T) {
	t.Parallel()

	destinationXML := domainXML("", destinationDisks)

	fixture, err := migrateTo(t, migratingRecord(liveDisks), libvirtdomain.MigrateOptions{DestinationXML: destinationXML, DisksURI: disksURI})
	require.NoError(t, err)

	require.Len(t, fixture.migrations, 1)

	call := fixture.migrations[0]
	require.Equal(t, libvirt.MigrateLive|libvirt.MigratePeer2peer|libvirt.MigrateAutoConverge|libvirt.MigrateAbortOnError|libvirt.MigrateNonSharedDisk, call.flags)
	require.Equal(t, []string{"vda"}, call.disks, "the disk which stays is not copied, nor is the seed which changes path")
	require.Equal(t, disksURI, call.params[libvirt.MigrateParamDisksURI])
	require.Equal(t, "tcp://192.0.2.2", call.params[libvirt.MigrateParamURI])

	require.Equal(t, destinationFor(t, destinationXML,
		"/var/mnt/pool1/first__root.raw", "/var/mnt/local/first__root.raw",
		"/var/mnt/pool1/cloud-init-abc.iso", "/var/mnt/local/cloud-init-abc.iso",
	), call.params[libvirt.MigrateParamDestXML], "only the paths and the digests change")

	require.Contains(t, fixture.xmlFlags, uint32(libvirt.DomainXMLMigratable), "the migratable definition is read")
}

func TestMigrateOfflineKeepsTheGuestPausedAndCopiesTheDisks(t *testing.T) {
	t.Parallel()

	destinationXML := domainXML("", destinationDisks)

	// no downtime is asked of a paused domain, and the options of a live migration are not set
	fixture, err := migrateTo(t, migratingRecord(liveDisks), libvirtdomain.MigrateOptions{
		DestinationXML:        destinationXML,
		DisksURI:              disksURI,
		Offline:               true,
		MaxDowntimeMs:         250,
		BandwidthMiBPerSecond: 50,
	})
	require.NoError(t, err)

	require.Len(t, fixture.migrations, 1)
	require.Empty(t, fixture.downtimes)

	call := fixture.migrations[0]
	require.Equal(t, libvirt.MigratePeer2peer|libvirt.MigrateAbortOnError|libvirt.MigratePaused|libvirt.MigrateNonSharedDisk, call.flags,
		"neither live nor auto converging, and the guest stays paused")
	require.Equal(t, []string{"vda"}, call.disks)
	require.Equal(t, disksURI, call.params[libvirt.MigrateParamDisksURI])
	require.Equal(t, "50", call.params[libvirt.MigrateParamBandwidth], "the bandwidth limits the copy of the disks")

	require.Equal(t, destinationFor(t, destinationXML,
		"/var/mnt/pool1/first__root.raw", "/var/mnt/local/first__root.raw",
		"/var/mnt/pool1/cloud-init-abc.iso", "/var/mnt/local/cloud-init-abc.iso",
	), call.params[libvirt.MigrateParamDestXML])
}

func TestMigrateOfflineWithTheUnsafeFlag(t *testing.T) {
	t.Parallel()

	fixture, err := migrateTo(t, migratingRecord(liveDisks), libvirtdomain.MigrateOptions{
		DestinationXML: domainXML("", destinationDisks),
		DisksURI:       disksURI,
		Offline:        true,
		AllowUnsafe:    true,
	})
	require.NoError(t, err)

	require.Len(t, fixture.migrations, 1)
	require.Equal(t, libvirt.MigratePeer2peer|libvirt.MigrateAbortOnError|libvirt.MigratePaused|libvirt.MigrateUnsafe|libvirt.MigrateNonSharedDisk, fixture.migrations[0].flags)
}

func TestMigrateCopiesTheDisksNamedByPath(t *testing.T) {
	t.Parallel()

	// the destination has its own local pool of the same name, at the same path
	destinationXML := domainXML("", strings.ReplaceAll(liveDisks, "'", `"`))

	fixture, err := migrateTo(t, migratingRecord(liveDisks), libvirtdomain.MigrateOptions{
		DestinationXML: destinationXML,
		DisksURI:       disksURI,
		CopyPaths:      []string{"/var/mnt/pool1/first__root.raw"},
	})
	require.NoError(t, err)

	require.Len(t, fixture.migrations, 1)

	call := fixture.migrations[0]
	require.NotZero(t, call.flags&libvirt.MigrateNonSharedDisk)
	require.Equal(t, []string{"vda"}, call.disks)
	require.Equal(t, destinationFor(t, destinationXML), call.params[libvirt.MigrateParamDestXML])
}

func TestMigrateWithOnlyTheSeedChangingPathCopiesNothing(t *testing.T) {
	t.Parallel()

	destinationXML := domainXML("", strings.ReplaceAll(liveDisks, "'", `"`))
	destinationXML = strings.Replace(destinationXML, "/var/mnt/pool1/cloud-init-abc.iso", "/var/mnt/local/cloud-init-abc.iso", 1)

	fixture, err := migrateTo(t, migratingRecord(liveDisks), libvirtdomain.MigrateOptions{DestinationXML: destinationXML, DisksURI: disksURI})
	require.NoError(t, err)

	require.Len(t, fixture.migrations, 1)

	call := fixture.migrations[0]
	require.Zero(t, call.flags&libvirt.MigrateNonSharedDisk, "without the list, libvirt would copy every writable disk")
	require.Empty(t, call.disks)
	require.NotContains(t, call.params, libvirt.MigrateParamDisksURI)
	require.Equal(t, destinationFor(t, destinationXML, "/var/mnt/pool1/cloud-init-abc.iso", "/var/mnt/local/cloud-init-abc.iso"), call.params[libvirt.MigrateParamDestXML])
}

func TestMigrateKeepsEveryPathWithoutAnyChange(t *testing.T) {
	t.Parallel()

	destinationXML := domainXML("", strings.ReplaceAll(liveDisks, "'", `"`))

	fixture, err := migrateTo(t, migratingRecord(liveDisks), libvirtdomain.MigrateOptions{DestinationXML: destinationXML, DisksURI: disksURI})
	require.NoError(t, err)

	require.Equal(t, []migrationCall{{
		domain:      ownedDomain,
		destination: "qemu+tcp://192.0.2.2:16509/system",
		params:      map[string]string{libvirt.MigrateParamURI: "tcp://192.0.2.2"},
		flags:       libvirt.MigrateLive | libvirt.MigratePeer2peer | libvirt.MigrateAutoConverge | libvirt.MigrateAbortOnError,
	}}, fixture.migrations)
}

func TestMigrateRefusesAPathItCannotEditOnce(t *testing.T) {
	t.Parallel()

	destinationXML := domainXML("", destinationDisks)

	for name, disks := range map[string]string{
		"not found": strings.Replace(liveDisks, "<source file='/var/mnt/pool1/first__root.raw'", "<source file = '/var/mnt/pool1/first__root.raw'", 1),
		"found twice": liveDisks +
			`<disk type='file' device='disk'><source file='/var/mnt/pool1/first__root.raw'/><target dev='vdc' bus='virtio'/></disk>`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fixture, err := migrateTo(t, migratingRecord(disks), libvirtdomain.MigrateOptions{DestinationXML: destinationXML, DisksURI: disksURI, MaxDowntimeMs: 100})
			require.ErrorContains(t, err, "/var/mnt/pool1/first__root.raw")
			require.Empty(t, fixture.migrations, "libvirt is not called")
			require.Empty(t, fixture.downtimes, "nothing was changed before the refusal")
		})
	}
}

func TestMigrateRefusesACopyWithoutASocket(t *testing.T) {
	t.Parallel()

	fixture, err := migrateTo(t, migratingRecord(liveDisks), libvirtdomain.MigrateOptions{DestinationXML: domainXML("", destinationDisks)})
	require.ErrorContains(t, err, "no socket")
	require.Empty(t, fixture.migrations)
}

func TestMigrateRefusesAPathToCopyWhichIsNoDisk(t *testing.T) {
	t.Parallel()

	destinationXML := domainXML("", strings.ReplaceAll(liveDisks, "'", `"`))

	fixture, err := migrateTo(t, migratingRecord(liveDisks), libvirtdomain.MigrateOptions{
		DestinationXML: destinationXML,
		DisksURI:       disksURI,
		CopyPaths:      []string{"/var/mnt/pool1/cloud-init-abc.iso"},
	})
	require.ErrorContains(t, err, "/var/mnt/pool1/cloud-init-abc.iso")
	require.Empty(t, fixture.migrations)
}

func TestAdoptableChecksTheFileBehindEachDisk(t *testing.T) {
	t.Parallel()

	const (
		rendered = `<domain type="kvm"><name>first</name><devices>` +
			`<disk type="file" device="disk"><source file="/var/mnt/local/first__root.raw"/><target dev="vda"/></disk></devices></domain>`
		path = "/var/mnt/local/first__root.raw"
	)

	domain := libvirtdomain.Domain{Name: ownedDomain, UUID: libvirtdomain.UUID(uuid.MustParse(machineUUID), ownedDomain)}

	// the destination writes the digest of the definition it renders, which a domain with the same digest may not honor
	client, finished, served := openDomainFixture(t)
	require.NoError(t, client.Start(domain, rendered))
	client.Close()
	require.NoError(t, <-served)

	started := (<-finished).records[ownedDomain]

	for name, test := range map[string]struct {
		path string
		want bool
	}{
		"same file":    {path: path, want: true},
		"another file": {path: "/var/mnt/pool1/first__root.raw"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			record := started
			record.xml = strings.Replace(started.xml, path, test.path, 1)

			client, _, served := openDomainFixture(t, record)

			adoptable, err := client.Adoptable(domain, rendered)
			require.NoError(t, err)
			require.Equal(t, test.want, adoptable)
			client.Close()
			require.NoError(t, <-served)
		})
	}
}
