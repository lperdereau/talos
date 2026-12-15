// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package domain

import (
	"fmt"
	"time"

	"github.com/digitalocean/go-libvirt"
)

// JobType is the type of the job of a domain.
type JobType int

// Job types.
const (
	JobNone JobType = iota
	JobRunning
	JobCompleted
	JobFailed
	JobCancelled
)

// DataStats counts the bytes of one kind of data a job transfers.
type DataStats struct {
	Total          uint64
	Processed      uint64
	Remaining      uint64
	BytesPerSecond uint64
}

// MemoryStats counts the guest memory a migration transfers.
type MemoryStats struct {
	DataStats

	// Iteration is the pass over the memory, which starts again for the pages the guest dirtied.
	Iteration           uint64
	DirtyBytesPerSecond uint64
}

// JobStats are the statistics of a job of a domain.
type JobStats struct {
	Type    JobType
	Elapsed time.Duration
	// Downtime is the expected downtime while the job runs, and the measured one once it completed.
	Downtime time.Duration
	Memory   MemoryStats
	Disk     DataStats
}

// JobStats reads the statistics of the job running on a domain, of type JobNone when there is none.
func (c *client) JobStats(d Domain) (JobStats, error) {
	return c.jobStats(d, 0)
}

// CompletedJobStats reads the statistics of the job which completed last on a domain, of type JobNone when there is none.
func (c *client) CompletedJobStats(d Domain) (JobStats, error) {
	return c.jobStats(d, libvirt.DomainJobStatsCompleted|libvirt.DomainJobStatsKeepCompleted)
}

func (c *client) jobStats(d Domain, flags libvirt.DomainGetJobStatsFlags) (JobStats, error) {
	if err := validateDomain(d); err != nil {
		return JobStats{}, err
	}

	found, exists, err := c.lookup(d)
	if err != nil {
		return JobStats{}, err
	}

	if !exists {
		return JobStats{}, ErrDomainNotRunning
	}

	jobType, params, err := c.rpc.DomainGetJobStats(found, flags)
	if err != nil {
		return JobStats{}, fmt.Errorf("error reading the job statistics of domain %q: %w", d.Name, err)
	}

	return jobStatsFromParams(libvirt.DomainJobType(jobType), params), nil
}

func jobStatsFromParams(jobType libvirt.DomainJobType, params []libvirt.TypedParam) JobStats {
	stats := JobStats{Type: jobTypeFrom(jobType)}

	var pageSize, dirtyPages uint64

	for _, param := range params {
		value, ok := unsigned(param.Value)
		if !ok {
			continue
		}

		switch param.Field {
		case libvirt.DomainJobTimeElapsed:
			stats.Elapsed = time.Duration(value) * time.Millisecond
		case libvirt.DomainJobDowntime:
			stats.Downtime = time.Duration(value) * time.Millisecond
		case libvirt.DomainJobMemoryDirtyRate:
			dirtyPages = value
		case libvirt.DomainJobMemoryPageSize:
			pageSize = value
		case libvirt.DomainJobMemoryIteration:
			stats.Memory.Iteration = value
		default:
			stats.Memory.DataStats.set(param.Field, value, memoryFields)
			stats.Disk.set(param.Field, value, diskFields)
		}
	}

	// libvirt gives the dirty rate in pages
	stats.Memory.DirtyBytesPerSecond = dirtyPages * pageSize

	return stats
}

type dataFields struct {
	total, processed, remaining, bytesPerSecond string
}

var (
	memoryFields = dataFields{libvirt.DomainJobMemoryTotal, libvirt.DomainJobMemoryProcessed, libvirt.DomainJobMemoryRemaining, libvirt.DomainJobMemoryBps}
	diskFields   = dataFields{libvirt.DomainJobDiskTotal, libvirt.DomainJobDiskProcessed, libvirt.DomainJobDiskRemaining, libvirt.DomainJobDiskBps}
)

func (d *DataStats) set(field string, value uint64, fields dataFields) {
	switch field {
	case fields.total:
		d.Total = value
	case fields.processed:
		d.Processed = value
	case fields.remaining:
		d.Remaining = value
	case fields.bytesPerSecond:
		d.BytesPerSecond = value
	}
}

func jobTypeFrom(jobType libvirt.DomainJobType) JobType {
	switch jobType {
	case libvirt.DomainJobBounded, libvirt.DomainJobUnbounded:
		return JobRunning
	case libvirt.DomainJobCompleted:
		return JobCompleted
	case libvirt.DomainJobFailed:
		return JobFailed
	case libvirt.DomainJobCancelled:
		return JobCancelled
	case libvirt.DomainJobNone:
		return JobNone
	default:
		return JobNone
	}
}

func unsigned(value libvirt.TypedParamValue) (uint64, bool) {
	switch v := value.I.(type) {
	case uint64:
		return v, true
	case uint32:
		return uint64(v), true
	case int64:
		return uint64(v), v >= 0
	case int32:
		return uint64(v), v >= 0
	default:
		return 0, false
	}
}
