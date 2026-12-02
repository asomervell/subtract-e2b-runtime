//go:build linux

package server

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/shared/pkg/mtls"
)

func TestLiveMemoryResizeRequiresAuthorizedService(t *testing.T) {
	t.Parallel()
	const operator = "spiffe://example.internal/ns/subtract/sa/resize-agent"
	callers, err := mtls.ParseAllowList([]string{operator}, mtls.WithoutWildcards())
	require.NoError(t, err)
	s := &Server{liveMemoryResizeCallers: callers}

	require.Equal(t, codes.Unauthenticated, status.Code(s.authorizeLiveMemoryResize(t.Context())))
	unverified := mtls.ContextWithPeer(t.Context(), mtls.Peer{ID: operator, TLS: true})
	require.Equal(t, codes.Unauthenticated, status.Code(s.authorizeLiveMemoryResize(unverified)))
	other := mtls.ContextWithPeer(t.Context(), mtls.Peer{ID: operator + "-other", TLS: true, ChainVerified: true})
	require.Equal(t, codes.PermissionDenied, status.Code(s.authorizeLiveMemoryResize(other)))
	verified := mtls.ContextWithPeer(t.Context(), mtls.Peer{ID: operator, TLS: true, ChainVerified: true})
	require.NoError(t, s.authorizeLiveMemoryResize(verified))
}

func TestLiveMemoryReservationsFollowReleases(t *testing.T) {
	t.Parallel()
	const burst = 2048
	mem := pool(3072, 1024, 512)
	mem.memory.HugePagesBase = 2560
	mem.memory.HugePagesBaseRead = true
	s := &Server{hugePages: &hugePageAdmission{readFresh: mem.read}}

	release, err := s.reserveResizePages(t.Context(), burst)
	require.NoError(t, err)
	_, err = s.reserveResizePages(t.Context(), burst)
	require.Equal(t, codes.ResourceExhausted, status.Code(err))

	release(burst / 2)
	_, err = s.reserveResizePages(t.Context(), burst)
	require.Equal(t, codes.ResourceExhausted, status.Code(err))

	release(burst)
	next, err := s.reserveResizePages(t.Context(), burst)
	require.NoError(t, err)
	release(burst)
	_, err = s.reserveResizePages(t.Context(), burst)
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	next(burst)
}

func TestLiveMemoryReservationsRequireCurrentPool(t *testing.T) {
	t.Parallel()
	mem := pool(6144, 0, 0)
	s := &Server{hugePages: &hugePageAdmission{read: mem.read, readFresh: mem.read}}

	_, err := s.reserveResizePages(t.Context(), 2048)
	require.Equal(t, codes.Unavailable, status.Code(err))
	mem.memory.HugePagesBaseRead = true
	mem.memory.HugePagesBase = 6144
	mem.err = errors.New("could not read meminfo")
	_, err = s.reserveResizePages(t.Context(), 2048)
	require.Equal(t, codes.Unavailable, status.Code(err))
}
