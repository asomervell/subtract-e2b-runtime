//go:build linux

package sandbox

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

type liveResizeDevice struct {
	fakeHotplug
}

func (f *liveResizeDevice) MemoryHotplugStatus(ctx context.Context) (fc.MemoryHotplugStatus, error) {
	status, err := f.fakeHotplug.MemoryHotplugStatus(ctx)
	status.TotalMB = 2048
	status.SlotMB = fc.MemoryHotplugSlotMiB

	return status, err
}

func liveResizeSandbox() (*Sandbox, *liveResizeDevice) {
	device := &liveResizeDevice{}
	sbx := &Sandbox{
		Metadata: &Metadata{Config: &Config{
			RamMB:            2048,
			HugePages:        true,
			LiveMemoryResize: true,
		}},
		memoryHotplugMB: 2048,
		hotplugOps:      device,
	}
	sbx.liveMemoryResize.readGuestMetrics = func(context.Context) (*Metrics, error) {
		device.mu.Lock()
		defer device.mu.Unlock()

		return &Metrics{MemTotal: (2048 + device.plugged) << 20, MemUsed: 128 << 20}, nil
	}

	return sbx, device
}

func TestLiveMemoryShrinkRequiresWorkingSetHeadroom(t *testing.T) {
	sbx, device := liveResizeSandbox()
	reserve := func(int64) (func(int64), error) { return func(int64) {}, nil }
	_, err := sbx.ResizeMemory(t.Context(), 4096, reserve)
	require.NoError(t, err)

	sbx.liveMemoryResize.readGuestMetrics = func(context.Context) (*Metrics, error) {
		return &Metrics{MemTotal: 4000 << 20, MemUsed: 2304 << 20}, nil
	}
	result, err := sbx.ResizeMemory(t.Context(), 2048, reserve)
	require.ErrorIs(t, err, ErrLiveMemoryShrinkUnsafe)
	require.Equal(t, LiveMemoryResizeStatus{RequestedMB: 4096, PluggedMB: 4096, ChargedMB: 4096}, result)
	require.Equal(t, []int64{2048}, device.sent())

	sbx.liveMemoryResize.readGuestMetrics = func(context.Context) (*Metrics, error) {
		return nil, context.DeadlineExceeded
	}
	_, err = sbx.ResizeMemory(t.Context(), 2048, reserve)
	require.ErrorIs(t, err, ErrLiveMemoryResizeUnavailable)
	require.Equal(t, []int64{2048}, device.sent())
}

func TestLiveMemoryResizeGrowAndReclaim(t *testing.T) {
	sbx, device := liveResizeSandbox()
	var calls []int64
	reserve := func(mb int64) (func(int64), error) {
		calls = append(calls, mb)

		return func(mb int64) { calls = append(calls, -mb) }, nil
	}
	for _, size := range []int64{2560, 4096, 2304, 2048} {
		status, err := sbx.ResizeMemory(t.Context(), size, reserve)
		require.NoError(t, err)
		require.Equal(t, LiveMemoryResizeStatus{RequestedMB: size, PluggedMB: size, ChargedMB: size}, status)
		require.Equal(t, int64(2048), sbx.ConfiguredMemoryMB(), "temporary grants never change the persisted size")
		require.Equal(t, size, sbx.MemoryMB())
		require.Equal(t, size == 2048, sbx.LiveMemoryResizeSnapshotReady())
	}
	require.Equal(t, []int64{512, 1536, -1536, -256, -256}, calls)
	require.Equal(t, []int64{512, 2048, 256, 0}, device.sent())
}

func TestLiveMemoryResizeRejectsBeforePatch(t *testing.T) {
	sbx, device := liveResizeSandbox()
	denied := errors.New("worker capacity exhausted")
	var admissionCalls int
	reserve := func(int64) (func(int64), error) {
		admissionCalls++

		return nil, denied
	}
	_, err := sbx.ResizeMemory(t.Context(), 3000, reserve)
	require.ErrorIs(t, err, fc.ErrMemoryRequestInvalid)
	_, err = sbx.ResizeMemory(t.Context(), 4096, reserve)
	require.ErrorIs(t, err, denied)
	require.Equal(t, 1, admissionCalls)
	require.Empty(t, device.sent())
	require.True(t, sbx.LiveMemoryResizeSnapshotReady())
}

func TestLiveMemoryResizeAmbiguousPatchRetainsCharge(t *testing.T) {
	sbx, device := liveResizeSandbox()
	device.requestErr = errors.New("connection reset")
	var outstanding int64
	reserve := func(mb int64) (func(int64), error) {
		outstanding += mb

		return func(mb int64) { outstanding -= mb }, nil
	}
	_, err := sbx.ResizeMemory(t.Context(), 4096, reserve)
	require.ErrorIs(t, err, ErrLiveMemoryResizePending)
	require.Equal(t, int64(2048), outstanding)
	require.False(t, sbx.BeginCheckpoint())

	device.requestErr = fcFault(http.StatusBadRequest, "Virtio memory error: Device is not active")
	_, err = sbx.ResizeMemory(t.Context(), 4096, reserve)
	require.Error(t, err)
	require.Equal(t, int64(2048), outstanding, "a failed retry cannot clear an earlier ambiguous patch")
	_, err = sbx.ResizeMemory(t.Context(), 2048, reserve)
	require.ErrorIs(t, err, ErrLiveMemoryResizePending)
	require.Equal(t, []int64{2048, 2048}, device.sent(), "conflicting target never reached the device")

	device.requestErr = nil
	_, err = sbx.ResizeMemory(t.Context(), 4096, reserve)
	require.NoError(t, err)
	require.Equal(t, int64(2048), outstanding, "retry uses the existing reservation")
	_, err = sbx.ResizeMemory(t.Context(), 2048, reserve)
	require.NoError(t, err)
	require.Zero(t, outstanding)
	require.True(t, sbx.BeginCheckpoint())
	sbx.EndCheckpoint()
}

func TestLiveMemoryResizeShrinkPendingRetainsChargeUntilStatusConfirms(t *testing.T) {
	sbx, device := liveResizeSandbox()
	var outstanding int64
	reserve := func(mb int64) (func(int64), error) {
		outstanding += mb

		return func(mb int64) { outstanding -= mb }, nil
	}
	_, err := sbx.ResizeMemory(t.Context(), 4096, reserve)
	require.NoError(t, err)
	device.plugAfter = 100

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	status, err := sbx.ResizeMemory(ctx, 2048, reserve)
	require.ErrorIs(t, err, ErrLiveMemoryResizePending)
	require.Equal(t, int64(4096), status.ChargedMB)
	require.Equal(t, int64(2048), outstanding)
	require.False(t, sbx.BeginCheckpoint())

	device.plugAfter = 0
	status, err = sbx.LiveMemoryResizeStatus(t.Context())
	require.NoError(t, err)
	require.Equal(t, LiveMemoryResizeStatus{RequestedMB: 2048, PluggedMB: 2048, ChargedMB: 2048}, status)
	require.Zero(t, outstanding)
	require.True(t, sbx.BeginCheckpoint())
	sbx.EndCheckpoint()
}

func TestLiveMemoryResizeRetryReappliesPendingTarget(t *testing.T) {
	sbx, device := liveResizeSandbox()
	var admissions int
	reserve := func(int64) (func(int64), error) {
		admissions++

		return func(int64) {}, nil
	}
	_, err := sbx.ResizeMemory(t.Context(), 4096, reserve)
	require.NoError(t, err)
	device.plugAfter = 100

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	_, err = sbx.ResizeMemory(ctx, 2048, reserve)
	cancel()
	require.ErrorIs(t, err, ErrLiveMemoryResizePending)

	// The first status read still reports the pending unplug. An explicit
	// retry sends the same target to wake the guest's driver.
	device.plugAfter = 1
	status, err := sbx.ResizeMemory(t.Context(), 2048, reserve)
	require.NoError(t, err)
	require.Equal(t, LiveMemoryResizeStatus{RequestedMB: 2048, PluggedMB: 2048, ChargedMB: 2048}, status)
	require.Equal(t, []int64{2048, 0, 0}, device.sent())
	require.Equal(t, 1, admissions)
}

func TestLiveMemoryResizeRejectionReturnsNewCharge(t *testing.T) {
	sbx, device := liveResizeSandbox()
	device.requestErr = fcFault(http.StatusBadRequest, "Virtio memory error: Device is not active")
	var outstanding int64
	reserve := func(mb int64) (func(int64), error) {
		outstanding += mb

		return func(mb int64) { outstanding -= mb }, nil
	}
	_, err := sbx.ResizeMemory(t.Context(), 4096, reserve)
	require.ErrorContains(t, err, "not active")
	require.Zero(t, outstanding)
	require.True(t, sbx.LiveMemoryResizeSnapshotReady())
}

func TestLiveMemoryResizeReleasesOnVMMExit(t *testing.T) {
	sbx, _ := liveResizeSandbox()
	sbx.process = &fc.Process{Exit: utils.NewErrorOnce()}
	released := make(chan int64, 1)
	_, err := sbx.ResizeMemory(t.Context(), 4096, func(int64) (func(int64), error) {
		return func(mb int64) { released <- mb }, nil
	})
	require.NoError(t, err)
	require.Equal(t, int64(4096), sbx.MemoryMB())
	sbx.process.Exit.SetError(nil)

	select {
	case mb := <-released:
		require.Equal(t, int64(2048), mb)
	case <-time.After(time.Second):
		t.Fatal("VMM exit did not release burst capacity")
	}
	require.Eventually(t, sbx.LiveMemoryResizeSnapshotReady, time.Second, time.Millisecond)
}
