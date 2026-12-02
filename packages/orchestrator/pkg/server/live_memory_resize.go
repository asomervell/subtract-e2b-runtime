//go:build linux

package server

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/mtls"
)

const resizeMemoryTimeout = 15 * time.Second

// ResizeMemory is restricted to the internal worker service. Each request pins
// an execution so a delayed retry cannot alter its replacement.
func (s *Server) ResizeMemory(ctx context.Context, req *orchestrator.SandboxResizeMemoryRequest) (*orchestrator.SandboxResizeMemoryResponse, error) {
	if !s.config.EnableLiveMemoryResize {
		return nil, status.Error(codes.FailedPrecondition, "live memory resize is disabled on this worker")
	}
	if err := s.authorizeLiveMemoryResize(ctx); err != nil {
		return nil, err
	}
	if req.GetSandboxId() == "" || req.GetExecutionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "sandbox ID and execution ID are required")
	}

	releaseWork := s.info.TrackWork()
	defer releaseWork()
	ctx, cancel := context.WithTimeout(ctx, resizeMemoryTimeout)
	defer cancel()

	sbx, ok, err := s.sandboxFactory.Sandboxes.AwaitBoot(ctx, req.GetSandboxId())
	if err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if !ok || sbx.Runtime.ExecutionID != req.GetExecutionId() {
		return nil, status.Error(codes.NotFound, "sandbox execution not found on this worker")
	}

	var result sandbox.LiveMemoryResizeStatus
	if req.MemoryMb == nil {
		result, err = sbx.LiveMemoryResizeStatus(ctx)
	} else {
		result, err = sbx.ResizeMemory(ctx, req.GetMemoryMb(), func(deltaMB int64) (func(int64), error) {
			return s.reserveResizePages(ctx, deltaMB)
		})
	}
	if err != nil {
		return nil, liveMemoryResizeRPCError(err)
	}

	return &orchestrator.SandboxResizeMemoryResponse{
		RequestedMb: result.RequestedMB,
		PluggedMb:   result.PluggedMB,
		ChargedMb:   result.ChargedMB,
	}, nil
}

func (s *Server) authorizeLiveMemoryResize(ctx context.Context) error {
	peer, ok := mtls.PeerFromContext(ctx)
	if !ok || !peer.ChainVerified {
		return status.Error(codes.Unauthenticated, "verified service identity required")
	}
	if !s.liveMemoryResizeCallers.Allows(peer.ID) {
		return status.Error(codes.PermissionDenied, "service is not authorized to resize memory")
	}

	return nil
}

func liveMemoryResizeRPCError(err error) error {
	switch {
	case errors.Is(err, fc.ErrMemoryRequestInvalid):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, sandbox.ErrLiveMemoryResizeUnavailable), errors.Is(err, sandbox.ErrLiveMemoryResizeActive),
		errors.Is(err, sandbox.ErrLiveMemoryShrinkUnsafe):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, sandbox.ErrLiveMemoryResizePending):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, sandbox.ErrSandboxOperationInProgress), errors.Is(err, sandbox.ErrSandboxMigrating):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	case status.Code(err) != codes.Unknown:
		return err
	default:
		return status.Error(codes.Internal, "could not resize sandbox memory")
	}
}

func (s *Server) configureLiveMemoryResize(config *sandbox.Config, filesystemBooted bool, regionMB, requestedMB int64) error {
	if !s.config.EnableLiveMemoryResize {
		return nil
	}
	if filesystemBooted || requestedMB != 0 || regionMB <= 0 {
		return status.Error(codes.FailedPrecondition, "this worker requires a memory-backed template with a hotplug region and boot-size memory")
	}
	config.LiveMemoryResize = true

	return nil
}

// reserveResizePages tracks the full grant: anonymous HugeTLB can allocate
// after the RPC returns. It deliberately counts that grant alongside used pages
// as a conservative pilot limit. Only the persistent 2 MiB pool is guaranteed.
func (s *Server) reserveResizePages(ctx context.Context, mb int64) (func(int64), error) {
	if mb <= 0 || mb > 1<<31 {
		return nil, status.Error(codes.InvalidArgument, "invalid memory reservation")
	}
	a := s.hugePages
	if a == nil || a.readFresh == nil {
		return nil, status.Error(codes.Unavailable, "worker has no fresh hugepage accounting")
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	m, err := a.readFresh(ctx)
	if err != nil || m == nil || !m.HugePagesBaseRead || m.HugePageSizeBytes != 2<<20 {
		return nil, status.Error(codes.Unavailable, "worker cannot read its persistent 2 MiB hugepage pool")
	}
	committed := m.HugePagesUsed + m.HugePagesReserved
	free := m.HugePagesBase - min(m.HugePagesBase, committed)
	pending := hugePagesFor(a.pendingMiB, m.HugePageSizeBytes)
	if pending > free || hugePagesFor(mb, m.HugePageSizeBytes) > free-pending {
		return nil, status.Error(codes.ResourceExhausted, "worker has insufficient hugepages for this memory grant")
	}

	a.pendingMiB += mb
	remaining := mb

	return func(releasedMB int64) {
		a.mu.Lock()
		defer a.mu.Unlock()
		released := min(max(releasedMB, 0), remaining)
		remaining -= released
		a.pendingMiB -= released
	}, nil
}
