// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package domain_test

import (
	"encoding/binary"
	"fmt"
	"net"
	"slices"
	"strconv"
	"testing"

	libvirt "github.com/digitalocean/go-libvirt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	libvirtdomain "github.com/siderolabs/talos/internal/pkg/libvirt/domain"
)

const (
	procedureMigratePerform3Params = 305
	procedureMigrateSetMaxDowntime = 166
	procedureAbortJob              = 164
	procedureGetJobStats           = 298

	// typedParamUllong is the type of an unsigned 64 bit typed parameter, typedParamString of a string.
	typedParamUllong = 4
	typedParamString = 7
)

type downtimeCall struct {
	domain string
	millis uint64
	flags  uint32
}

// migrationCall is what a source daemon is asked to do by Migrate.
type migrationCall struct {
	domain      string
	destination string
	params      map[string]string
	// disks are the values of the parameter which names a disk to copy, which a call may repeat
	disks []string
	flags libvirt.DomainMigrateFlags
}

// decodeMigration reads a DOMAIN_MIGRATE_PERFORM3_PARAMS call: the domain, the optional destination
// URI, string typed parameters, the cookie and the flags.
func decodeMigration(payload []byte) (migrationCall, error) {
	readUint := func() uint32 {
		value := binary.BigEndian.Uint32(payload[:4])
		payload = payload[4:]

		return value
	}

	readString := func() string {
		length := readUint()
		value := string(payload[:length])
		payload = payload[(length+3)/4*4:]

		return value
	}

	var call migrationCall

	call.domain = readString()
	payload = payload[16:] // domain UUID

	readUint() // domain ID

	if readUint() == 1 {
		call.destination = readString()
	}

	call.params = map[string]string{}

	for range readUint() {
		field := readString()

		switch kind := readUint(); kind {
		case typedParamString:
			if field == libvirt.MigrateParamMigrateDisks {
				call.disks = append(call.disks, readString())

				continue
			}

			call.params[field] = readString()
		case typedParamUllong:
			call.params[field] = strconv.FormatUint(binary.BigEndian.Uint64(payload[:8]), 10)
			payload = payload[8:]
		default:
			return migrationCall{}, fmt.Errorf("parameter %q has unexpected type %d", field, kind)
		}
	}

	if cookie := readUint(); cookie != 0 {
		return migrationCall{}, fmt.Errorf("unexpected %d byte cookie", cookie)
	}

	call.flags = libvirt.DomainMigrateFlags(readUint())

	if len(payload) != 0 {
		return migrationCall{}, fmt.Errorf("%d trailing bytes", len(payload))
	}

	return call, nil
}

// handleMigrate records a migration and completes it: the domain leaves this daemon.
func (f *domainWireFixture) handleMigrate(conn net.Conn, call []byte) error {
	migration, err := decodeMigration(call[24:])
	if err != nil {
		return err
	}

	f.migrations = append(f.migrations, migration)

	delete(f.records, migration.domain)

	return replyCall(conn, call, binary.BigEndian.AppendUint32(nil, 0)) // empty cookie
}

// handleMigration answers the procedures which migrate a domain or abort its migration.
func (f *domainWireFixture) handleMigration(conn net.Conn, call []byte, procedure uint32) (bool, error) {
	switch procedure {
	case procedureMigratePerform3Params:
		return true, f.handleMigrate(conn, call)
	case procedureMigrateSetMaxDowntime:
		return true, f.handleMaxDowntime(conn, call)
	case procedureAbortJob:
		return true, f.handleAbortJob(conn, call)
	case procedureGetJobStats:
		return true, f.handleJobStats(conn, call)
	default:
		return false, nil
	}
}

func (f *domainWireFixture) handleMaxDowntime(conn net.Conn, call []byte) error {
	payload := call[24:]
	name := decodeString(payload)
	payload = payload[(4+len(name)+3)/4*4+16+4:] // domain name, UUID and ID

	if len(payload) != 12 {
		return fmt.Errorf("max downtime arguments are %d bytes, expected 12", len(payload))
	}

	f.downtimes = append(f.downtimes, downtimeCall{
		domain: name,
		millis: binary.BigEndian.Uint64(payload[:8]),
		flags:  binary.BigEndian.Uint32(payload[8:]),
	})

	if record := f.records[name]; record.downtimeError != libvirt.ErrOk {
		return replyDomainError(conn, call, record.downtimeError)
	}

	return replyCall(conn, call, nil)
}

func (f *domainWireFixture) handleAbortJob(conn net.Conn, call []byte) error {
	name := decodeString(call[24:])
	f.aborts = append(f.aborts, name)

	if record := f.records[name]; record.abortError != libvirt.ErrOk {
		return replyDomainError(conn, call, record.abortError)
	}

	return replyCall(conn, call, nil)
}

func TestMigrate(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		unsafe bool
		flags  libvirt.DomainMigrateFlags
	}{
		"safe": {
			flags: libvirt.MigrateLive | libvirt.MigratePeer2peer | libvirt.MigrateAutoConverge | libvirt.MigrateAbortOnError,
		},
		"unsafe": {
			unsafe: true,
			flags: libvirt.MigrateLive | libvirt.MigratePeer2peer | libvirt.MigrateAutoConverge |
				libvirt.MigrateAbortOnError | libvirt.MigrateUnsafe,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			record := ownedRecord()
			client, finished, served := openDomainFixture(t, record)

			err := client.Migrate(record.identity, libvirtdomain.MigrateOptions{
				DestinationURI: "qemu+tcp://192.0.2.2:16509/system",
				MigrationURI:   "tcp://192.0.2.2",
				AllowUnsafe:    test.unsafe,
			})
			require.NoError(t, err)
			client.Close()
			require.NoError(t, <-served)

			fixture := <-finished
			require.Equal(t, []migrationCall{{
				domain:      ownedDomain,
				destination: "qemu+tcp://192.0.2.2:16509/system",
				params:      map[string]string{libvirt.MigrateParamURI: "tcp://192.0.2.2"},
				flags:       test.flags,
			}}, fixture.migrations)
			require.NotContains(t, fixture.records, ownedDomain, "the domain leaves this host")
		})
	}
}

func TestMigrateBandwidthAndDowntime(t *testing.T) {
	t.Parallel()

	const flags = libvirt.MigrateLive | libvirt.MigratePeer2peer | libvirt.MigrateAutoConverge | libvirt.MigrateAbortOnError

	for name, test := range map[string]struct {
		options   libvirtdomain.MigrateOptions
		params    map[string]string
		downtimes []downtimeCall
	}{
		"neither": {
			params: map[string]string{libvirt.MigrateParamURI: "tcp://192.0.2.2"},
		},
		"bandwidth": {
			options: libvirtdomain.MigrateOptions{BandwidthMiBPerSecond: 100},
			params:  map[string]string{libvirt.MigrateParamURI: "tcp://192.0.2.2", libvirt.MigrateParamBandwidth: "100"},
		},
		"downtime": {
			options:   libvirtdomain.MigrateOptions{MaxDowntimeMs: 250},
			params:    map[string]string{libvirt.MigrateParamURI: "tcp://192.0.2.2"},
			downtimes: []downtimeCall{{domain: ownedDomain, millis: 250}},
		},
		"both": {
			options:   libvirtdomain.MigrateOptions{BandwidthMiBPerSecond: 1 << 40, MaxDowntimeMs: 100},
			params:    map[string]string{libvirt.MigrateParamURI: "tcp://192.0.2.2", libvirt.MigrateParamBandwidth: "1099511627776"},
			downtimes: []downtimeCall{{domain: ownedDomain, millis: 100}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			record := ownedRecord()
			client, finished, served := openDomainFixture(t, record)

			test.options.DestinationURI = "qemu+tcp://192.0.2.2:16509/system"
			test.options.MigrationURI = "tcp://192.0.2.2"

			err := client.Migrate(record.identity, test.options)
			require.NoError(t, err)
			client.Close()
			require.NoError(t, <-served)

			fixture := <-finished
			require.Equal(t, []migrationCall{{
				domain:      ownedDomain,
				destination: "qemu+tcp://192.0.2.2:16509/system",
				params:      test.params,
				flags:       flags,
			}}, fixture.migrations)
			require.Equal(t, test.downtimes, fixture.downtimes)

			if len(test.downtimes) > 0 {
				require.Less(t, slices.Index(fixture.calls, procedureMigrateSetMaxDowntime), slices.Index(fixture.calls, procedureMigratePerform3Params),
					"the downtime is set before the migration starts")
			}
		})
	}
}

func TestMigrateFailsBeforeStartingWhenTheDowntimeIsRefused(t *testing.T) {
	t.Parallel()

	record := ownedRecord()
	record.downtimeError = libvirt.ErrOperationInvalid
	client, finished, served := openDomainFixture(t, record)

	err := client.Migrate(record.identity, libvirtdomain.MigrateOptions{
		DestinationURI: "qemu+tcp://192.0.2.2:16509/system",
		MigrationURI:   "tcp://192.0.2.2",
		MaxDowntimeMs:  100,
	})
	require.ErrorContains(t, err, "maximum downtime")
	client.Close()
	require.NoError(t, <-served)

	fixture := <-finished
	require.Empty(t, fixture.migrations, "no migration started")
	require.Contains(t, fixture.records, ownedDomain)
}

func TestAbortMigration(t *testing.T) {
	t.Parallel()

	record := ownedRecord()
	client, finished, served := openDomainFixture(t, record)

	require.NoError(t, client.AbortMigration(record.identity))
	client.Close()
	require.NoError(t, <-served)

	require.Equal(t, []string{ownedDomain}, (<-finished).aborts)
}

func TestAbortMigrationWithoutAJob(t *testing.T) {
	t.Parallel()

	record := ownedRecord()
	record.abortError = libvirt.ErrOperationInvalid
	client, finished, served := openDomainFixture(t, record)

	require.ErrorIs(t, client.AbortMigration(record.identity), libvirtdomain.ErrNoMigration)
	client.Close()
	require.NoError(t, <-served)

	require.Equal(t, []string{ownedDomain}, (<-finished).aborts)
}

func TestAbortMigrationReportsOtherFailures(t *testing.T) {
	t.Parallel()

	record := ownedRecord()
	record.abortError = libvirt.ErrInternalError
	client, _, served := openDomainFixture(t, record)

	err := client.AbortMigration(record.identity)
	require.Error(t, err)
	require.NotErrorIs(t, err, libvirtdomain.ErrNoMigration)
	client.Close()
	require.NoError(t, <-served)
}

func TestAbortMigrationRefusesAnAbsentDomain(t *testing.T) {
	t.Parallel()

	domain := libvirtdomain.Domain{Name: ownedDomain, UUID: libvirtdomain.UUID(uuid.MustParse(machineUUID), ownedDomain)}
	client, finished, served := openDomainFixture(t)

	require.ErrorIs(t, client.AbortMigration(domain), libvirtdomain.ErrDomainNotRunning)
	client.Close()
	require.NoError(t, <-served)

	require.Zero(t, countProcedure((<-finished).calls, procedureAbortJob))
}

func TestMigrateRefusesAnAbsentDomain(t *testing.T) {
	t.Parallel()

	domain := libvirtdomain.Domain{Name: ownedDomain, UUID: libvirtdomain.UUID(uuid.MustParse(machineUUID), ownedDomain)}
	client, finished, served := openDomainFixture(t)

	err := client.Migrate(domain, libvirtdomain.MigrateOptions{DestinationURI: "qemu+tcp://192.0.2.2/system"})
	require.ErrorIs(t, err, libvirtdomain.ErrDomainNotRunning)
	client.Close()
	require.NoError(t, <-served)

	require.Zero(t, countProcedure((<-finished).calls, procedureMigratePerform3Params))
}

func TestMigrateRefusesADomainThisMachineDoesNotOwn(t *testing.T) {
	t.Parallel()

	domain := libvirtdomain.Domain{Name: ownedDomain, UUID: libvirtdomain.UUID(uuid.MustParse(machineUUID), ownedDomain)}
	unmarked := domainRecord{identity: domain, xml: `<domain><name>first</name></domain>`}
	client, finished, served := openDomainFixture(t, unmarked)

	err := client.Migrate(domain, libvirtdomain.MigrateOptions{DestinationURI: "qemu+tcp://192.0.2.2/system"})
	require.ErrorContains(t, err, "no Talos ownership metadata")
	client.Close()
	require.NoError(t, <-served)

	require.Empty(t, (<-finished).migrations)
}

func TestAdoptable(t *testing.T) {
	t.Parallel()

	const (
		rendered = `<domain type="kvm"><name>first</name><vcpu>1</vcpu></domain>`
		other    = `<domain type="kvm"><name>first</name><vcpu>2</vcpu></domain>`
	)

	domain := libvirtdomain.Domain{Name: ownedDomain, UUID: libvirtdomain.UUID(uuid.MustParse(machineUUID), ownedDomain)}

	// What Start leaves behind is what a migration brings over.
	started := func(t *testing.T) domainRecord {
		t.Helper()

		client, finished, served := openDomainFixture(t)
		require.NoError(t, client.Start(domain, rendered))
		client.Close()
		require.NoError(t, <-served)

		return (<-finished).records[ownedDomain]
	}

	for name, test := range map[string]struct {
		prepare  func(*domainRecord)
		rendered string
		want     bool
	}{
		"same definition":  {rendered: rendered, want: true},
		"other definition": {rendered: other},
		"persistent": {
			prepare:  func(r *domainRecord) { r.persistent = true },
			rendered: rendered,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			record := started(t)
			if test.prepare != nil {
				test.prepare(&record)
			}

			client, finished, served := openDomainFixture(t, record)

			adoptable, err := client.Adoptable(domain, test.rendered)
			require.NoError(t, err)
			require.Equal(t, test.want, adoptable)
			client.Close()
			require.NoError(t, <-served)

			fixture := <-finished
			require.Zero(t, countProcedure(fixture.calls, 10))
			require.Zero(t, countProcedure(fixture.calls, 12))
		})
	}

	t.Run("absent", func(t *testing.T) {
		t.Parallel()

		client, finished, served := openDomainFixture(t)

		adoptable, err := client.Adoptable(domain, rendered)
		require.NoError(t, err)
		require.False(t, adoptable)
		client.Close()
		require.NoError(t, <-served)

		require.Zero(t, countProcedure((<-finished).calls, 14))
	})
}
