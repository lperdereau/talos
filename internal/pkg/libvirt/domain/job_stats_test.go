// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package domain_test

import (
	"encoding/binary"
	"net"
	"testing"
	"time"

	libvirt "github.com/digitalocean/go-libvirt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	libvirtdomain "github.com/siderolabs/talos/internal/pkg/libvirt/domain"
)

const (
	typedParamLlong = 3

	jobBounded   = 1
	jobCompleted = 3
)

// jobRecord is what libvirt answers the read of a job with: its type, and the unsigned parameters
// it reports, which a negative value turns into a signed one.
type jobRecord struct {
	kind   int32
	params map[string]int64
}

// jobRead is a read of the job statistics, with the flags it carried.
type jobRead struct {
	domain string
	flags  libvirt.DomainGetJobStatsFlags
}

func (f *domainWireFixture) handleJobStats(conn net.Conn, call []byte) error {
	payload := call[24:]
	name := decodeString(payload)
	payload = payload[(4+len(name)+3)/4*4+16+4:] // domain name, UUID and ID

	flags := libvirt.DomainGetJobStatsFlags(binary.BigEndian.Uint32(payload))
	f.jobReads = append(f.jobReads, jobRead{domain: name, flags: flags})

	record := f.records[name].job
	if flags&libvirt.DomainJobStatsCompleted != 0 {
		record = f.records[name].completedJob
	}

	reply := binary.BigEndian.AppendUint32(nil, uint32(record.kind))
	reply = binary.BigEndian.AppendUint32(reply, uint32(len(record.params)))

	for field, value := range record.params {
		reply = append(reply, encodeString(field)...)

		if value < 0 {
			reply = binary.BigEndian.AppendUint32(reply, typedParamLlong)
		} else {
			reply = binary.BigEndian.AppendUint32(reply, typedParamUllong)
		}

		reply = binary.BigEndian.AppendUint64(reply, uint64(value))
	}

	return replyCall(conn, call, reply)
}

func TestJobStatsMapsWhatLibvirtReports(t *testing.T) {
	t.Parallel()

	record := ownedRecord()
	record.job = jobRecord{kind: jobBounded, params: map[string]int64{
		libvirt.DomainJobTimeElapsed:     4500,
		libvirt.DomainJobDowntime:        300,
		libvirt.DomainJobMemoryTotal:     1 << 30,
		libvirt.DomainJobMemoryProcessed: 412 << 20,
		libvirt.DomainJobMemoryRemaining: 612 << 20,
		libvirt.DomainJobMemoryBps:       380 << 20,
		libvirt.DomainJobMemoryIteration: 2,
		libvirt.DomainJobMemoryDirtyRate: 3072,
		libvirt.DomainJobMemoryPageSize:  4096,
		libvirt.DomainJobDiskTotal:       8 << 30,
		libvirt.DomainJobDiskProcessed:   2 << 30,
		libvirt.DomainJobDiskRemaining:   6 << 30,
		libvirt.DomainJobDiskBps:         410 << 20,
		libvirt.DomainJobDataTotal:       9 << 30,
	}}

	client, finished, served := openDomainFixture(t, record)

	stats, err := client.JobStats(record.identity)
	require.NoError(t, err)
	client.Close()
	require.NoError(t, <-served)

	require.Equal(t, libvirtdomain.JobStats{
		Type:     libvirtdomain.JobRunning,
		Elapsed:  4500 * time.Millisecond,
		Downtime: 300 * time.Millisecond,
		Memory: libvirtdomain.MemoryStats{
			DataStats:           libvirtdomain.DataStats{Total: 1 << 30, Processed: 412 << 20, Remaining: 612 << 20, BytesPerSecond: 380 << 20},
			Iteration:           2,
			DirtyBytesPerSecond: 12 << 20,
		},
		Disk: libvirtdomain.DataStats{Total: 8 << 30, Processed: 2 << 30, Remaining: 6 << 30, BytesPerSecond: 410 << 20},
	}, stats)

	require.Equal(t, []jobRead{{domain: ownedDomain}}, (<-finished).jobReads)
}

func TestJobStatsWithoutAJob(t *testing.T) {
	t.Parallel()

	record := ownedRecord()
	client, _, served := openDomainFixture(t, record)

	stats, err := client.JobStats(record.identity)
	require.NoError(t, err)
	require.Equal(t, libvirtdomain.JobStats{}, stats)
	client.Close()
	require.NoError(t, <-served)
}

func TestJobStatsIgnoresWhatItDoesNotUnderstand(t *testing.T) {
	t.Parallel()

	record := ownedRecord()
	record.job = jobRecord{kind: jobBounded, params: map[string]int64{
		libvirt.DomainJobMemoryTotal:      -1,
		libvirt.DomainJobCompressionBytes: 42,
		libvirt.DomainJobMemoryDirtyRate:  100,
	}}

	client, _, served := openDomainFixture(t, record)

	stats, err := client.JobStats(record.identity)
	require.NoError(t, err)
	require.Equal(t, libvirtdomain.JobStats{Type: libvirtdomain.JobRunning}, stats,
		"a negative count is not one, and a dirty rate without a page size says nothing")
	client.Close()
	require.NoError(t, <-served)
}

func TestCompletedJobStatsAreKept(t *testing.T) {
	t.Parallel()

	record := ownedRecord()
	record.completedJob = jobRecord{kind: jobCompleted, params: map[string]int64{
		libvirt.DomainJobTimeElapsed:     21400,
		libvirt.DomainJobDowntime:        74,
		libvirt.DomainJobMemoryTotal:     1 << 30,
		libvirt.DomainJobMemoryProcessed: 1 << 30,
	}}

	client, finished, served := openDomainFixture(t, record)

	stats, err := client.CompletedJobStats(record.identity)
	require.NoError(t, err)
	client.Close()
	require.NoError(t, <-served)

	require.Equal(t, libvirtdomain.JobCompleted, stats.Type)
	require.Equal(t, 74*time.Millisecond, stats.Downtime)
	require.Equal(t, 21400*time.Millisecond, stats.Elapsed)
	require.EqualValues(t, 1<<30, stats.Memory.Processed)

	require.Equal(t, []jobRead{{
		domain: ownedDomain,
		flags:  libvirt.DomainJobStatsCompleted | libvirt.DomainJobStatsKeepCompleted,
	}}, (<-finished).jobReads, "reading them again must find them")
}

func TestJobStatsOfAnAbsentDomain(t *testing.T) {
	t.Parallel()

	identity := libvirtdomain.Domain{Name: ownedDomain, UUID: libvirtdomain.UUID(uuid.MustParse(machineUUID), ownedDomain)}
	client, finished, served := openDomainFixture(t)

	_, err := client.JobStats(identity)
	require.ErrorIs(t, err, libvirtdomain.ErrDomainNotRunning)

	_, err = client.CompletedJobStats(identity)
	require.ErrorIs(t, err, libvirtdomain.ErrDomainNotRunning)

	client.Close()
	require.NoError(t, <-served)

	require.Empty(t, (<-finished).jobReads)
}
