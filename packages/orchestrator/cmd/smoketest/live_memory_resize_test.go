//go:build linux

package smoketest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	hostmetrics "github.com/e2b-dev/infra/packages/orchestrator/pkg/metrics"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/artifact"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	sbxtemplate "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/config"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/templates"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

const (
	liveSmokeBootMiB       = 2048
	liveSmokeKernelVersion = "vmlinux-6.1.190_17e6ac9"
	liveSmokeResizeTimeout = 30 * time.Second
)

var errLiveSmokeCapacity = errors.New("worker burst capacity is already in use")

// TestLiveMemoryResizeSmoke needs a dedicated worker with at least 6 GiB of
// free persistent 2 MiB hugepages in addition to the usual smoketest prerequisites.
// Set E2B_LIVE_MEMORY_SMOKE_BURST_MIB=8192 to test the upper pilot limit; that
// run needs 10 GiB. E2B_LIVE_MEMORY_SMOKE_PRESSURE=1 also attempts a shrink
// while the populated tmpfs still needs the additional RAM.
func TestLiveMemoryResizeSmoke(t *testing.T) { //nolint:paralleltest // the fixture changes environment and examines the host hugepage pool
	if os.Getenv("E2B_LIVE_MEMORY_SMOKE") != "1" {
		t.Skip("set E2B_LIVE_MEMORY_SMOKE=1 on a dedicated hugepage worker")
	}
	checkPrerequisites(t)
	var burstMiB int64 = 4096
	if requested := os.Getenv("E2B_LIVE_MEMORY_SMOKE_BURST_MIB"); requested != "" {
		size, err := strconv.ParseInt(requested, 10, 64)
		require.NoError(t, err)
		require.Contains(t, []int64{4096, 8192}, size)
		burstMiB = size
	}
	deltaMiB := burstMiB - liveSmokeBootMiB
	minimumPoolMiB := 2*liveSmokeBootMiB + deltaMiB

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	pool, err := hostmetrics.NewHostMetrics().GetMemoryMetrics(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2<<20, pool.HugePageSizeBytes, "hugepage size")
	require.GreaterOrEqual(t, pool.HugePagesTotal, pool.HugePagesUsed+pool.HugePagesReserved+uint64(minimumPoolMiB/2),
		"test needs at least %d MiB of free hugepages", minimumPoolMiB)

	dataDir := t.TempDir()
	envdPath := findOrBuildEnvd(t)
	setupLocalDirs(t, dataDir)
	setupEnvVars(t, dataDir, envdPath)
	downloadLiveSmokeKernel(t, dataDir)
	downloadFC(t, dataDir, featureflags.DefaultFirecrackerV1_17_0Version)

	baseImage := prepareSmokeImage(t, ctx)
	infra := newTestInfra(t, ctx)
	defer infra.close(ctx)

	buildID := uuid.NewString()
	buildCtx, cancelBuild := context.WithTimeout(ctx, smokeBuildTimeout)
	defer cancelBuild()
	result, err := infra.builder.Build(buildCtx, storage.Paths{BuildID: buildID}, config.TemplateConfig{
		Version:            templates.TemplateV2LatestVersion,
		TemplateID:         "smoke-live-memory",
		Force:              new(true),
		VCpuCount:          2,
		MemoryMB:           liveSmokeBootMiB,
		MaxMemoryMB:        burstMiB,
		DiskSizeMB:         512,
		FreeDiskSizeMB:     512,
		HugePages:          true,
		KernelVersion:      liveSmokeKernelVersion,
		FirecrackerVersion: featureflags.DefaultFirecrackerV1_17_0Version,
		FromImage:          baseImage,
		// A separate reclaim mechanism would obscure the host pool change on unplug.
		FreePageReporting: false,
		FreePageHinting:   false,
	}, zaptest.NewLogger(t).Core())
	require.NoError(t, err)
	require.Equal(t, deltaMiB, result.MemoryHotplugMB)

	tmpl, release, err := infra.templateCache.GetTemplatePinned(ctx, buildID, false, false)
	require.NoError(t, err)
	defer release()

	first := resumeLiveMemoryGuest(t, ctx, infra, tmpl, result.EnvdVersion)
	defer func() { require.NoError(t, first.Close(context.WithoutCancel(ctx))) }()
	second := resumeLiveMemoryGuest(t, ctx, infra, tmpl, result.EnvdVersion)
	defer func() { require.NoError(t, second.Close(context.WithoutCancel(ctx))) }()

	burst := &liveSmokeBudget{limit: deltaMiB}
	firstBefore := liveSmokeMemTotal(t, ctx, first)
	secondBefore := liveSmokeMemTotal(t, ctx, second)
	firstAlive := liveSmokeProcess(t, ctx, first)
	secondAlive := liveSmokeProcess(t, ctx, second)

	resizeLiveSmokeGuest(t, ctx, first, burstMiB, burst)
	awaitLiveSmokeMemTotal(t, ctx, first, firstBefore+((deltaMiB-256)<<10), firstBefore+(deltaMiB<<10))
	assertLiveSmokeCapacityRefused(t, ctx, second, burstMiB, burst)

	liveSmokeTouchMemory(t, ctx, first, burstMiB)
	runLiveSmokeCommand(t, ctx, first, "rm /mnt/elastic-smoke/pages && umount /mnt/elastic-smoke")
	firstPeak := liveSmokeHugePagesUsed(t, ctx)
	resizeLiveSmokeGuest(t, ctx, first, liveSmokeBootMiB, burst)
	assertLiveSmokeReclaimed(t, ctx, firstPeak)
	awaitLiveSmokeMemTotal(t, ctx, first, firstBefore-(32<<10), firstBefore+(32<<10))
	firstAlive()

	resizeLiveSmokeGuest(t, ctx, second, burstMiB, burst)
	awaitLiveSmokeMemTotal(t, ctx, second, secondBefore+((deltaMiB-256)<<10), secondBefore+(deltaMiB<<10))
	assertLiveSmokeCapacityRefused(t, ctx, first, burstMiB, burst)

	liveSmokeTouchMemory(t, ctx, second, burstMiB)
	if os.Getenv("E2B_LIVE_MEMORY_SMOKE_PRESSURE") == "1" {
		assertLiveSmokeShrinkPending(t, ctx, second, burstMiB, burst)
		assertLiveSmokeCapacityRefused(t, ctx, first, burstMiB, burst)
		secondAlive()
	}
	runLiveSmokeCommand(t, ctx, second, "rm /mnt/elastic-smoke/pages && umount /mnt/elastic-smoke")
	secondPeak := liveSmokeHugePagesUsed(t, ctx)
	resizeLiveSmokeGuest(t, ctx, second, liveSmokeBootMiB, burst)
	assertLiveSmokeReclaimed(t, ctx, secondPeak)
	awaitLiveSmokeMemTotal(t, ctx, second, secondBefore-(32<<10), secondBefore+(32<<10))
	firstAlive()
	secondAlive()
}

func assertLiveSmokeShrinkPending(t *testing.T, ctx context.Context, sbx *sandbox.Sandbox, burstMiB int64, budget *liveSmokeBudget) {
	t.Helper()
	runLiveSmokeCommand(t, ctx, sbx, "test $(wc -l < /proc/swaps) -eq 1")
	started := time.Now()
	result, err := sbx.ResizeMemory(ctx, liveSmokeBootMiB, budget.reserve)
	t.Logf("%s shrink with a populated tmpfs returned %+v after %s", sbx.Runtime.SandboxID, result, time.Since(started))
	require.ErrorIs(t, err, sandbox.ErrLiveMemoryResizePending)
	require.EqualValues(t, liveSmokeBootMiB, result.RequestedMB)
	require.Greater(t, result.PluggedMB, int64(liveSmokeBootMiB))
	require.Equal(t, burstMiB, result.ChargedMB)
}

// The pinned E2B kernel includes the virtio-mem driver on both architectures.
func downloadLiveSmokeKernel(t *testing.T, dataDir string) {
	t.Helper()
	arch := utils.TargetArch()
	url := fmt.Sprintf("https://storage.googleapis.com/e2b-artifact-binaries/kernels/%s/%s/%s", liveSmokeKernelVersion, arch, artifact.KernelFileName)
	dst := filepath.Join(dataDir, "kernels", liveSmokeKernelVersion, arch, artifact.KernelFileName)
	downloadFile(t, url, dst, 0o644)
}

func resumeLiveMemoryGuest(t *testing.T, ctx context.Context, infra *testInfra, tmpl sbxtemplate.Template, envdVersion string) *sandbox.Sandbox {
	t.Helper()

	token := "live-memory-smoke"
	start := time.Now()
	sbx, err := infra.factory.ResumeSandbox(ctx, tmpl, sandbox.NewConfig(sandbox.Config{
		BaseTemplateID:   "smoke-live-memory",
		Vcpu:             2,
		RamMB:            liveSmokeBootMiB,
		HugePages:        true,
		LiveMemoryResize: true,
		Envd:             sandbox.EnvdMetadata{AccessToken: &token, Version: envdVersion},
		FirecrackerConfig: fc.Config{
			KernelVersion:      liveSmokeKernelVersion,
			FirecrackerVersion: featureflags.DefaultFirecrackerV1_17_0Version,
		},
	}), sandboxtypes.RuntimeMetadata{
		TemplateID:  "smoke-live-memory",
		TeamID:      "smoke",
		SandboxID:   "sbx-live-memory-" + uuid.NewString(),
		ExecutionID: uuid.NewString(),
	}, start, start.Add(10*time.Minute), nil)
	require.NoError(t, err)

	return sbx
}

// The test ledger holds only enough capacity for one burst. The host pool is
// measured separately so allowing the next grant alone cannot pass the test.
type liveSmokeBudget struct {
	mu    sync.Mutex
	used  int64
	limit int64
}

func (b *liveSmokeBudget) reserve(deltaMiB int64) (func(int64), error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.used+deltaMiB > b.limit {
		return nil, errLiveSmokeCapacity
	}
	b.used += deltaMiB

	return func(releasedMiB int64) {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.used -= releasedMiB
	}, nil
}

func resizeLiveSmokeGuest(t *testing.T, ctx context.Context, sbx *sandbox.Sandbox, targetMiB int64, budget *liveSmokeBudget) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, liveSmokeResizeTimeout)
	defer cancel()
	started := time.Now()
	result, err := sbx.ResizeMemory(ctx, targetMiB, budget.reserve)
	t.Logf("%s resize to %d MiB returned %+v after %s", sbx.Runtime.SandboxID, targetMiB, result, time.Since(started))
	require.NoError(t, err)
	require.Equal(t, targetMiB, result.RequestedMB)
	require.Equal(t, targetMiB, result.PluggedMB)
	require.Equal(t, targetMiB, result.ChargedMB)
}

func assertLiveSmokeCapacityRefused(t *testing.T, ctx context.Context, sbx *sandbox.Sandbox, burstMiB int64, budget *liveSmokeBudget) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, liveSmokeResizeTimeout)
	defer cancel()
	result, err := sbx.ResizeMemory(ctx, burstMiB, budget.reserve)
	require.ErrorIs(t, err, errLiveSmokeCapacity)
	require.EqualValues(t, liveSmokeBootMiB, result.RequestedMB)
	require.EqualValues(t, liveSmokeBootMiB, result.PluggedMB)
	require.EqualValues(t, liveSmokeBootMiB, result.ChargedMB)
}

func liveSmokeHugePagesUsed(t *testing.T, ctx context.Context) uint64 {
	t.Helper()
	m, err := hostmetrics.NewHostMetrics().GetMemoryMetrics(ctx)
	require.NoError(t, err)

	return m.HugePagesUsed
}

func assertLiveSmokeReclaimed(t *testing.T, ctx context.Context, peak uint64) {
	t.Helper()
	const minPagesReclaimed = 64 // 128 MiB of physically touched hotplug memory
	require.GreaterOrEqual(t, peak, uint64(minPagesReclaimed))
	var current uint64
	for deadline := time.Now().Add(2 * time.Second); ; {
		current = liveSmokeHugePagesUsed(t, ctx)
		if current <= peak-minPagesReclaimed || time.Now().After(deadline) || ctx.Err() != nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	require.LessOrEqual(t, current, peak-minPagesReclaimed, "hot-unplug returned backing pages to the host")
	t.Logf("hot-unplug returned %d MiB of resident hugepages", 2*(peak-current))
}

func liveSmokeTouchMemory(t *testing.T, ctx context.Context, sbx *sandbox.Sandbox, burstMiB int64) {
	t.Helper()
	// Writing beyond total boot RAM forces some of the hotplug region to be
	// physically backed. The tmpfs avoids a large disk write.
	writeMiB := burstMiB/2 + 256
	command := fmt.Sprintf(`set -e
group=$(awk -F: '$1 == "0" { print $3 }' /proc/self/cgroup)
limit_file="/sys/fs/cgroup${group%%/}/memory.max"
if [ -f "$limit_file" ]; then
    ready=false
    for attempt in $(seq 1 50); do
        limit=$(cat "$limit_file")
        if [ "$limit" = max ] || [ "$limit" -gt %d ]; then
            ready=true
            break
        fi
        sleep 0.1
    done
    if [ "$ready" != true ]; then
        echo "guest workload cgroup did not resize: memory.max=$limit" >&2
        exit 1
    fi
fi
mkdir -p /mnt/elastic-smoke
mount -t tmpfs -o size=%dM tmpfs /mnt/elastic-smoke
dd if=/dev/zero of=/mnt/elastic-smoke/pages bs=1M count=%d status=none`,
		(writeMiB+256)<<20, writeMiB+256, writeMiB)
	runLiveSmokeCommand(t, ctx, sbx, command)
}

func awaitLiveSmokeMemTotal(t *testing.T, ctx context.Context, sbx *sandbox.Sandbox, minKiB, maxKiB int64) {
	t.Helper()
	var total int64
	for deadline := time.Now().Add(5 * time.Second); ; {
		total = liveSmokeMemTotal(t, ctx, sbx)
		if total >= minKiB && total <= maxKiB {
			return
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("%s MemTotal = %d KiB, want %d–%d KiB", sbx.Runtime.SandboxID, total, minKiB, maxKiB)
}

func liveSmokeMemTotal(t *testing.T, ctx context.Context, sbx *sandbox.Sandbox) int64 {
	t.Helper()
	output := runLiveSmokeCommand(t, ctx, sbx, `awk '/^MemTotal:/ { print $2 }' /proc/meminfo`)
	value, err := strconv.ParseInt(output, 10, 64)
	require.NoError(t, err)

	return value
}

// Retain a real guest process over the resize. Check the boot ID and the PID's
// kernel start time so a restart or replacement process cannot satisfy it.
func liveSmokeProcess(t *testing.T, ctx context.Context, sbx *sandbox.Sandbox) func() {
	t.Helper()
	stream, err := sbx.StartEnvdShell(ctx, "/bin/sleep", []string{"300"}, "root", 5*time.Minute)
	require.NoError(t, err)
	t.Cleanup(func() { _ = stream.Close() })
	require.True(t, stream.Receive(), "start long-running guest process: %v", stream.Err())
	pid := stream.Msg().GetEvent().GetStart().GetPid()
	require.NotZero(t, pid)
	probe := fmt.Sprintf("set -e; cat /proc/sys/kernel/random/boot_id; awk '{ print $22 }' /proc/%d/stat", pid)
	before := runLiveSmokeCommand(t, ctx, sbx, probe)

	return func() {
		t.Helper()
		require.Equal(t, before, runLiveSmokeCommand(t, ctx, sbx, probe), "guest process and boot are unchanged")
	}
}

func runLiveSmokeCommand(t *testing.T, ctx context.Context, sbx *sandbox.Sandbox, command string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	stream, err := sbx.StartEnvdShell(ctx, "/bin/sh", []string{"-c", command}, "root", time.Minute)
	require.NoError(t, err)
	defer stream.Close()

	var stdout, stderr strings.Builder
	for stream.Receive() {
		event := stream.Msg().GetEvent()
		if data := event.GetData(); data != nil {
			stdout.Write(data.GetStdout())
			stderr.Write(data.GetStderr())
		}
		if end := event.GetEnd(); end != nil {
			require.Zero(t, end.GetExitCode(), "%s: %s", command, stderr.String())

			return strings.TrimSpace(stdout.String())
		}
	}
	require.NoError(t, stream.Err(), "%s: %s", command, stderr.String())
	t.Fatalf("guest command ended without an exit event: %s", command)

	return ""
}
