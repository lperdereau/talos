// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisord

import (
	"context"
	"fmt"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/siderolabs/talos/internal/pkg/libvirt/domain"
	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/resources/hypervisor"
)

const (
	// migrationPollInterval is how often the statistics of the migration are read.
	migrationPollInterval = time.Second

	// noJobTimeout is how long libvirt may report no job after the migration was asked for.
	noJobTimeout = time.Minute

	// defaultProgressTimeout is how long nothing may be transferred.
	defaultProgressTimeout = 150 * time.Second

	// completionTimeoutPerGiB bounds a migration with no completion timeout, by the data it transfers.
	completionTimeoutPerGiB = 150 * time.Second

	gib = 1 << 30
)

// migrationLimits tells when a migration has to be aborted.
type migrationLimits struct {
	started           time.Time
	progressTimeout   time.Duration
	completionTimeout time.Duration

	jobSeen      bool
	processed    uint64
	progressedAt time.Time
}

// rateMeter computes a rate from the change of a counter between two polls.
type rateMeter struct {
	processed uint64
	at        time.Time
}

// update returns the bytes per second since the previous poll, or since the start for the first one.
func (r *rateMeter) update(processed uint64, now time.Time) uint64 {
	var rate uint64

	if elapsed := now.Sub(r.at).Seconds(); elapsed > 0 && processed >= r.processed {
		rate = uint64(float64(processed-r.processed) / elapsed)
	}

	r.processed, r.at = processed, now

	return rate
}

func newMigrationLimits(started time.Time, in *machine.VirtualMachineMigrateRequest) *migrationLimits {
	limits := &migrationLimits{
		started:           started,
		progressTimeout:   in.GetProgressTimeout().AsDuration(),
		completionTimeout: in.GetCompletionTimeout().AsDuration(),
		progressedAt:      started,
	}

	if limits.progressTimeout == 0 {
		limits.progressTimeout = defaultProgressTimeout
	}

	return limits
}

// exceeded returns why the migration has to be aborted, or an empty string. A missing job is held
// against a migration which never had one only: one which ended has none either, for a moment.
func (l *migrationLimits) exceeded(now time.Time, job domain.JobStats) string {
	if job.Type != domain.JobRunning {
		if !l.jobSeen && now.Sub(l.started) >= noJobTimeout {
			return fmt.Sprintf("libvirt reports no migration job %s after it was asked for one", noJobTimeout)
		}

		return ""
	}

	l.jobSeen = true

	if processed := job.Memory.Processed + job.Disk.Processed; processed != l.processed {
		l.processed, l.progressedAt = processed, now
	}

	if idle := now.Sub(l.progressedAt); idle >= l.progressTimeout {
		return fmt.Sprintf("nothing was transferred for %s", l.progressTimeout)
	}

	if limit := l.completionLimit(job); limit > 0 && now.Sub(l.started) >= limit {
		return fmt.Sprintf("the migration did not complete within %s", limit)
	}

	return ""
}

func (l *migrationLimits) completionLimit(job domain.JobStats) time.Duration {
	if l.completionTimeout != 0 {
		return l.completionTimeout
	}

	return time.Duration(float64(job.Memory.Total+job.Disk.Total) / gib * float64(completionTimeoutPerGiB))
}

// watchMigration publishes the progress of the migration and aborts it when it exceeds a limit. It
// returns the function which stops watching.
func (s *Service) watchMigration(
	ctx context.Context,
	m *sourceMigration,
	identity domain.Domain,
	in *machine.VirtualMachineMigrateRequest,
	cancelSession context.CancelFunc,
) func() {
	ctx, cancel := context.WithCancel(ctx)
	watched := make(chan struct{})
	limits := newMigrationLimits(s.clock.Now(), in)

	go func() {
		defer close(watched)

		s.pollMigration(ctx, m, identity, limits, cancelSession)
	}()

	return func() {
		cancel()
		<-watched
	}
}

func (s *Service) pollMigration(ctx context.Context, m *sourceMigration, identity domain.Domain, limits *migrationLimits, cancelSession context.CancelFunc) {
	session, err := s.migrations(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Warn("cannot watch a virtual machine migration", zap.String("virtual_machine", m.name), zap.Error(err))
		}

		return
	}

	defer session.Close()

	ticker := s.clock.NewTicker(migrationPollInterval)
	defer ticker.Stop()

	// libvirt reports no rate for the disks
	diskRate := rateMeter{at: limits.started}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.Chan():
		}

		job, err := session.JobStats(identity)
		if err != nil {
			s.logger.Debug("cannot read the statistics of a virtual machine migration", zap.String("virtual_machine", m.name), zap.Error(err))

			continue
		}

		now := s.clock.Now()

		if job.Type == domain.JobRunning {
			job.Disk.BytesPerSecond = diskRate.update(job.Disk.Processed, now)
		}

		s.publishProgress(ctx, m, job, now)

		if reason := limits.exceeded(now, job); reason != "" {
			s.abortExceeded(ctx, m, reason, cancelSession)

			return
		}
	}
}

func (s *Service) publishProgress(ctx context.Context, m *sourceMigration, job domain.JobStats, now time.Time) {
	if job.Type != domain.JobRunning {
		return
	}

	if err := m.status.update(ctx, func(spec *hypervisor.VirtualMachineMigrationStatusSpec) {
		spec.Memory = hypervisor.VirtualMachineMigrationMemorySpec{
			Data:                dataSpec(job.Memory.DataStats),
			Pass:                job.Memory.Iteration,
			DirtyBytesPerSecond: job.Memory.DirtyBytesPerSecond,
		}
		spec.Disks = dataSpec(job.Disk)
		spec.Downtime = job.Downtime
		spec.Elapsed = now.Sub(spec.Started)
	}); err != nil {
		s.logger.Debug("cannot publish the progress of a virtual machine migration", zap.String("virtual_machine", m.name), zap.Error(err))
	}
}

func dataSpec(data domain.DataStats) hypervisor.VirtualMachineMigrationDataSpec {
	return hypervisor.VirtualMachineMigrationDataSpec{
		Total:          data.Total,
		Processed:      data.Processed,
		Remaining:      data.Remaining,
		BytesPerSecond: data.BytesPerSecond,
	}
}

// abortExceeded aborts the migration as MigrateAbort does. When libvirt has no job to abort, the
// call which asked for one is stuck: canceling its session ends it.
func (s *Service) abortExceeded(ctx context.Context, m *sourceMigration, reason string, cancelSession context.CancelFunc) {
	s.logger.Warn("aborting a virtual machine migration", zap.String("virtual_machine", m.name), zap.String("reason", reason))

	var err error

	if s.domains == nil {
		err = status.Error(codes.FailedPrecondition, "no domain connector")
	} else {
		err = m.abort(ctx, s, reason)
	}

	if err == nil {
		return
	}

	if status.Code(err) == codes.FailedPrecondition {
		m.setReason(reason)
		cancelSession()

		return
	}

	s.logger.Warn("failed to abort a virtual machine migration", zap.String("virtual_machine", m.name), zap.Error(err))
}
