package jobs

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestUnregisteringAnOlderRegistrationKeepsTheNewerOne(t *testing.T) {
	r := newRegistry()
	id := uuid.New()
	ctxA, cancelA := context.WithCancelCause(context.Background())
	ctxB, cancelB := context.WithCancelCause(context.Background())

	tokenA := r.register(id, cancelA)
	_ = r.register(id, cancelB)
	r.unregister(id, tokenA)

	require.True(t, r.cancel(id))
	require.ErrorIs(t, context.Cause(ctxB), ErrDeleted)
	require.NoError(t, ctxA.Err())
}
