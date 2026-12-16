package hitl

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
)

func TestReapRetriesFailedTerminalHook(t *testing.T) {
	ctx := context.Background()
	b := NewBroker(
		NewMemoryStore(),
		nil,
		WithPollInterval(20*time.Millisecond),
		withLease(30*time.Second, time.Second),
	)
	b.RegisterKind(testKind, validateTestAnswer)
	seedSuspended(t, b, "p1", "m1", time.Now().Add(-time.Minute))

	calls := 0
	hookErr := errors.New("message store temporarily unavailable")
	hooks := RunHooks{
		Closed: func(_ context.Context, _ *types.AgentPrompt, _ *types.AgentRunSuspension, _ string) error {
			calls++
			if calls == 1 {
				return hookErr
			}
			return nil
		},
	}

	now := time.Now()
	n, err := b.Reap(ctx, now.Add(time.Second), hooks)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	row, err := b.Store().Get(ctx, "p1")
	require.NoError(t, err)
	require.Equal(t, types.AgentPromptExpired, row.Status)

	n, err = b.Reap(ctx, now.Add(5*time.Second), hooks)
	require.NoError(t, err)
	require.Zero(t, n, "the cleanup lease prevents a concurrent duplicate retry")
	require.Equal(t, 1, calls)

	// The prompt is terminal immediately, but its assistant message still
	// needs the failed hook. A later sweep must retry that durable work.
	n, err = b.Reap(ctx, now.Add(time.Minute), hooks)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, 2, calls)

	state, err := b.Suspensions().Get(ctx, "m1")
	require.NoError(t, err)
	require.Nil(t, state, "the snapshot is removed after the message is closed")
	row, err = b.Store().Get(ctx, "p1")
	require.NoError(t, err)
	require.Equal(t, types.AgentPromptExpired, row.Status)
	require.Nil(t, row.LeaseUntil)
}

func TestReapRetriesTerminalHookAfterSupersedeFailure(t *testing.T) {
	ctx := context.Background()
	b := NewBroker(
		NewMemoryStore(),
		nil,
		WithPollInterval(20*time.Millisecond),
		withLease(30*time.Second, time.Second),
	)
	b.RegisterKind(testKind, validateTestAnswer)
	seedSuspended(t, b, "p1", "m1", time.Now().Add(time.Hour))

	calls := 0
	hooks := RunHooks{
		Closed: func(_ context.Context, _ *types.AgentPrompt, _ *types.AgentRunSuspension, _ string) error {
			calls++
			if calls == 1 {
				return errors.New("message store temporarily unavailable")
			}
			return nil
		},
	}

	n, err := b.SupersedeSession(ctx, "s1", hooks)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	n, err = b.Reap(ctx, time.Now().Add(time.Minute), hooks)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, 2, calls)

	state, err := b.Suspensions().Get(ctx, "m1")
	require.NoError(t, err)
	require.Nil(t, state)
	row, err := b.Store().Get(ctx, "p1")
	require.NoError(t, err)
	require.Equal(t, types.AgentPromptSuperseded, row.Status)
}
