//go:build linux

package sandbox

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
)

var (
	ErrLiveMemoryResizeUnavailable = errors.New("sandbox does not support live memory resize")
	ErrLiveMemoryResizeActive      = errors.New("return the sandbox to boot memory before taking a snapshot")
	ErrLiveMemoryResizePending     = errors.New("live memory resize has not settled")
	ErrLiveMemoryShrinkUnsafe      = errors.New("guest memory usage is too high to shrink safely")
)

const (
	liveMemoryResizeTimeout = 5 * time.Second
	liveMemoryResizePoll    = 20 * time.Millisecond
	liveMemoryUsageTimeout  = 500 * time.Millisecond
)

// LiveMemoryReserve admits a positive MiB delta against the worker's pool.
// Its callback releases up to that delta in parts as the VMM confirms unplugs
// or after its process exits. Admission also counts the physical pool usage.
type LiveMemoryReserve func(deltaMB int64) (release func(mb int64), err error)

// LiveMemoryResizeStatus counts the boot RAM in all fields. RequestedMB and
// PluggedMB come from Firecracker, and ChargedMB includes pending capacity.
type LiveMemoryResizeStatus struct {
	RequestedMB int64
	PluggedMB   int64
	ChargedMB   int64
}

type liveMemoryResizeCharge struct {
	mb      int64
	release func(int64)
}

// All state except the published charge is protected by Sandbox.updateMu.
type liveMemoryResizeState struct {
	chargedMB       atomic.Int64
	reservations    []liveMemoryResizeCharge
	uncertainTarget *int64
	watchingExit    bool
	// Tests may supply the guest metrics reader instead of an envd connection.
	readGuestMetrics func(context.Context) (*Metrics, error)
}

func (s *Sandbox) liveMemoryResizeEligible() bool {
	return s.Metadata != nil && s.Config != nil && s.Config.LiveMemoryResize &&
		s.Config.HugePages && s.Config.RamMB > 0 &&
		s.memoryHotplugMB > 0 && s.memoryHotplugRequestedMB == 0
}

// LiveMemoryResizeSnapshotReady reports whether a safe capture still matches
// the persisted sandbox's boot-only grant. Snapshot callers must also claim
// BeginCheckpoint or close update admission with MarkStoppingForSnapshot.
func (s *Sandbox) LiveMemoryResizeSnapshotReady() bool {
	return s.liveMemoryResize.chargedMB.Load() == 0
}

// LiveMemoryResizeStatus gives the current device state and charge. A settled
// change is reconciled even if the caller that issued it stopped waiting.
func (s *Sandbox) LiveMemoryResizeStatus(ctx context.Context) (LiveMemoryResizeStatus, error) {
	ctx, cancel := context.WithTimeout(ctx, pluggedMemoryReadTimeout)
	defer cancel()

	s.updateMu.Lock()
	defer s.updateMu.Unlock()

	status, err := s.liveMemoryHotplugStatus(ctx)
	if err != nil {
		return LiveMemoryResizeStatus{}, err
	}
	s.liveMemoryResize.reconcile(status)

	return s.liveMemoryStatus(status), nil
}

// ResizeMemory changes a running VM's memory in place. It returns when the
// device reports the new requested and plugged sizes or its bounded wait ends.
// Requests that may still take effect retain their worker charge.
func (s *Sandbox) ResizeMemory(ctx context.Context, totalMB int64, reserve LiveMemoryReserve) (LiveMemoryResizeStatus, error) {
	ctx, cancel := context.WithTimeout(ctx, liveMemoryResizeTimeout)
	defer cancel()

	var current LiveMemoryResizeStatus
	err := s.RunUpdate(func() error {
		if !s.checkpointInFlight.CompareAndSwap(false, true) {
			return ErrSandboxOperationInProgress
		}
		defer s.checkpointInFlight.Store(false)

		if err := ctx.Err(); err != nil {
			return err
		}
		if s.GuestPoweredOff() {
			return ErrLiveMemoryResizeUnavailable
		}
		status, err := s.resizeLiveMemory(ctx, totalMB, reserve)
		if s.liveMemoryResizeEligible() {
			current = s.liveMemoryStatus(status)
		}

		return err
	})

	return current, err
}

func (s *Sandbox) resizeLiveMemory(ctx context.Context, totalMB int64, reserve LiveMemoryReserve) (fc.MemoryHotplugStatus, error) {
	status, err := s.liveMemoryHotplugStatus(ctx)
	if err != nil {
		return status, err
	}
	state := &s.liveMemoryResize
	state.reconcile(status)
	target, err := liveMemoryTarget(totalMB, s.Config.RamMB, status)
	if err != nil {
		return status, err
	}
	if state.uncertainTarget != nil && *state.uncertainTarget != target {
		return status, fmt.Errorf("%w: retry the previous request for %d MiB first",
			ErrLiveMemoryResizePending, s.Config.RamMB+*state.uncertainTarget)
	}
	// An explicit retry of a pending target re-sends the config interrupt.
	// Linux virtio-mem otherwise backs off after busy pages block unplug.
	if status.RequestedMB != target || status.PluggedMB != target {
		if target < status.PluggedMB {
			if err := s.checkLiveMemoryShrink(ctx, status.PluggedMB, target); err != nil {
				return status, err
			}
		}
		if err := s.requestLiveMemory(ctx, target, reserve); err != nil {
			return status, err
		}
	}

	return s.waitForLiveMemory(ctx, status, target)
}

// checkLiveMemoryShrink leaves the running guest alone if its current working
// set cannot fit below the target's predicted envd limit. MemUsed excludes
// memory the guest kernel estimates it can safely reclaim. The sample cannot
// prevent concurrent allocations, so leave room for the kernel and envd.
func (s *Sandbox) checkLiveMemoryShrink(ctx context.Context, pluggedMB, targetMB int64) error {
	var m *Metrics
	var err error
	if read := s.liveMemoryResize.readGuestMetrics; read != nil {
		m, err = read(ctx)
	} else if checks := s.Checks(); checks != nil {
		m, err = checks.GetMetrics(ctx, liveMemoryUsageTimeout)
	}
	if err != nil || m == nil || m.MemUsed <= 0 || m.MemUsed > m.MemTotal {
		return fmt.Errorf("%w: guest memory metrics are unavailable", ErrLiveMemoryResizeUnavailable)
	}

	bootMB := s.Config.RamMB
	unavailable := max(0, ((bootMB+pluggedMB)<<20)-m.MemTotal)
	targetOnline := max(0, ((bootMB+targetMB)<<20)-unavailable)
	// Match envd's reserve for its cgroup limit, including the struct page
	// metadata for the memory remaining in the hotplug region.
	reserve := min(targetOnline/8, 128<<20) + (targetMB<<20)/64
	if m.MemUsed >= targetOnline-reserve {
		return fmt.Errorf("%w: guest uses %d MiB, safe target limit is %d MiB",
			ErrLiveMemoryShrinkUnsafe, m.MemUsed>>20, max(0, targetOnline-reserve)>>20)
	}

	return nil
}

func liveMemoryTarget(totalMB, bootMB int64, status fc.MemoryHotplugStatus) (int64, error) {
	if totalMB < bootMB || totalMB-bootMB > status.TotalMB || (totalMB-bootMB)%status.SlotMB != 0 {
		return 0, fmt.Errorf("%w: choose %d to %d MiB in steps of %d MiB",
			fc.ErrMemoryRequestInvalid, bootMB, bootMB+status.TotalMB, status.SlotMB)
	}
	// Larger targets may put hotplugged pages in an immovable kernel zone
	// under the current guest policy, preventing a return to the boot grant.
	if err := fc.ValidateMemoryHotplugRatio(bootMB, totalMB, fc.DefaultMemoryHotplugMaxRatio, "memory"); err != nil {
		return 0, fmt.Errorf("%w: %w", fc.ErrMemoryRequestInvalid, err)
	}

	return totalMB - bootMB, nil
}

func (s *Sandbox) liveMemoryHotplugStatus(ctx context.Context) (fc.MemoryHotplugStatus, error) {
	if !s.liveMemoryResizeEligible() || (s.Resources != nil && s.memory != nil && s.memory.PeekMemfd(ctx) != nil) {
		return fc.MemoryHotplugStatus{}, ErrLiveMemoryResizeUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, pluggedMemoryReadTimeout)
	defer cancel()
	status, err := s.memoryHotplug().MemoryHotplugStatus(ctx)
	if err != nil {
		return status, fmt.Errorf("read live memory resize status: %w", err)
	}
	if status.TotalMB != s.memoryHotplugMB || status.SlotMB <= 0 || status.SlotMB > status.TotalMB ||
		status.PluggedMB < 0 || status.RequestedMB < 0 || max(status.PluggedMB, status.RequestedMB) > s.liveMemoryResize.chargedMB.Load() {
		return status, fmt.Errorf("%w: unexpected virtio-mem configuration or size", ErrLiveMemoryResizeUnavailable)
	}
	s.lastPluggedMB.Store(status.PluggedMB)

	return status, nil
}

func (s *Sandbox) requestLiveMemory(ctx context.Context, target int64, reserve LiveMemoryReserve) error {
	state := &s.liveMemoryResize
	charge := state.chargedMB.Load()
	if target > charge {
		if reserve == nil {
			return fmt.Errorf("%w: worker capacity admission is unavailable", ErrLiveMemoryResizeUnavailable)
		}
		delta := target - charge
		release, err := reserve(delta)
		if err != nil {
			return err
		}
		if release == nil {
			return fmt.Errorf("%w: worker capacity admission returned no release", ErrLiveMemoryResizeUnavailable)
		}
		state.reservations = append(state.reservations, liveMemoryResizeCharge{mb: delta, release: release})
		state.chargedMB.Store(target)
		s.watchLiveMemoryExit()
	}

	// Firecracker writes the new request before signaling the guest, so even
	// an API error may leave it applied. An inactive device is rejected
	// before that write. Other failures keep the grant until a same-target
	// retry or a status read confirms the write.
	if err := s.memoryHotplug().RequestMemoryHotplug(ctx, target); err != nil {
		if fc.MemoryHotplugDeviceNotActive(err) {
			state.reduceCharge(charge)
		} else {
			state.uncertainTarget = &target

			return fmt.Errorf("%w: request live memory resize: %w", ErrLiveMemoryResizePending, err)
		}

		return fmt.Errorf("request live memory resize: %w", err)
	}
	state.uncertainTarget = nil

	return nil
}

func (s *Sandbox) waitForLiveMemory(ctx context.Context, status fc.MemoryHotplugStatus, target int64) (fc.MemoryHotplugStatus, error) {
	ticker := time.NewTicker(liveMemoryResizePoll)
	defer ticker.Stop()
	for status.RequestedMB != target || status.PluggedMB != target {
		next, err := s.liveMemoryHotplugStatus(ctx)
		if err != nil {
			return status, fmt.Errorf("%w: %w", ErrLiveMemoryResizePending, err)
		}
		status = next
		if status.RequestedMB == target && status.PluggedMB == target {
			break
		}
		select {
		case <-ctx.Done():
			return status, fmt.Errorf("%w: %w", ErrLiveMemoryResizePending, ctx.Err())
		case <-ticker.C:
		}
	}
	s.liveMemoryResize.reconcile(status)

	return status, nil
}

func (s *Sandbox) liveMemoryStatus(status fc.MemoryHotplugStatus) LiveMemoryResizeStatus {
	return LiveMemoryResizeStatus{
		RequestedMB: s.Config.RamMB + status.RequestedMB,
		PluggedMB:   s.Config.RamMB + status.PluggedMB,
		ChargedMB:   s.MemoryMB(),
	}
}

func (s *Sandbox) watchLiveMemoryExit() {
	state := &s.liveMemoryResize
	if state.watchingExit || s.process == nil {
		return
	}
	state.watchingExit = true
	go func() {
		<-s.process.Exit.Done()

		s.updateMu.Lock()
		defer s.updateMu.Unlock()
		state.reduceCharge(0)
	}()
}

func (s *liveMemoryResizeState) reconcile(status fc.MemoryHotplugStatus) {
	if s.uncertainTarget != nil {
		if status.RequestedMB != *s.uncertainTarget {
			return
		}
		s.uncertainTarget = nil
	}
	if status.RequestedMB == status.PluggedMB {
		// Drop the logical grant only after the device confirms completion.
		// Admission checks physical hugepage availability independently.
		s.reduceCharge(status.PluggedMB)
	}
}

func (s *liveMemoryResizeState) reduceCharge(target int64) {
	remainder := s.chargedMB.Load() - target
	for remainder > 0 {
		i := len(s.reservations) - 1
		hold := &s.reservations[i]
		freed := min(hold.mb, remainder)
		hold.release(freed)
		hold.mb -= freed
		remainder -= freed
		if hold.mb == 0 {
			s.reservations = s.reservations[:i]
		}
	}
	s.chargedMB.Store(target)
}
