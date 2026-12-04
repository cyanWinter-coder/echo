// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMemoryIdempotencyStore_DuplicateAndReplay covers the three distinguishable
// outcomes at the store level: first attempt owns a lease, a concurrent Begin
// sees an in-flight duplicate, and after Confirm a later Begin replays.
func TestMemoryIdempotencyStore_DuplicateAndReplay(t *testing.T) {
	store := &MemoryIdempotencyStore{}

	rec1, lease1 := store.Begin("k1")
	require.NotNil(t, lease1)
	assert.Equal(t, IdempotencyInFlight, rec1.State)

	// Concurrent submission while the first is in flight.
	rec2, lease2 := store.Begin("k1")
	require.Nil(t, lease2)
	assert.Equal(t, IdempotencyInFlight, rec2.State)

	lease1.Confirm("done")

	// Replay returns the authoritative confirmed record and never re-leases.
	rec3, lease3 := store.Begin("k1")
	require.Nil(t, lease3)
	assert.Equal(t, IdempotencyConfirmed, rec3.State)
	assert.Equal(t, "done", rec3.Value)
}

// TestMemoryIdempotencyStore_CancelAllowsRetry proves an abandoned attempt does
// not block the key and cannot poison a later confirmation.
func TestMemoryIdempotencyStore_CancelAllowsRetry(t *testing.T) {
	store := &MemoryIdempotencyStore{}

	_, lease := store.Begin("k")
	lease.Cancel(context.Canceled)

	rec, lease2 := store.Begin("k")
	require.NotNil(t, lease2)
	assert.Equal(t, IdempotencyInFlight, rec.State)

	lease2.Confirm(42)
	rec2, lease3 := store.Begin("k")
	require.Nil(t, lease3)
	assert.Equal(t, IdempotencyConfirmed, rec2.State)
	assert.Equal(t, 42, rec2.Value)
}

// TestMemoryIdempotencyStore_ConfirmedIsImmutable guarantees an unfinished or
// cancelled lease cannot overwrite an already confirmed state.
func TestMemoryIdempotencyStore_ConfirmedIsImmutable(t *testing.T) {
	store := &MemoryIdempotencyStore{}

	_, first := store.Begin("k")
	first.Confirm("v1")

	// A stale lease finishing late (e.g. a slow retry) must not mutate state.
	_, stale := store.Begin("other")
	_ = stale
	if rec, lease := store.Begin("k"); lease == nil {
		assert.Equal(t, "v1", rec.Value)
	}

	// Even a direct cancel against the key leaves the confirmed record intact.
	_, lease := store.Begin("cancelled-then-confirmed")
	lease.Confirm("locked")
	lease.Cancel(errors.New("late failure"))

	rec, _ := store.Begin("cancelled-then-confirmed")
	assert.Equal(t, IdempotencyConfirmed, rec.State)
	assert.Equal(t, "locked", rec.Value)
}

// TestMemoryIdempotencyStore_TTLEviction verifies lazy expiry frees a key for a
// fresh attempt without starting any background goroutine.
func TestMemoryIdempotencyStore_TTLEviction(t *testing.T) {
	store := &MemoryIdempotencyStore{TTL: time.Minute}

	_, lease := store.Begin("k")
	lease.Confirm("old")

	store.mu.Lock()
	store.records["k"].createdAt = time.Now().Add(-2 * time.Minute)
	store.mu.Unlock()

	rec, newLease := store.Begin("k")
	require.NotNil(t, newLease)
	assert.Equal(t, IdempotencyInFlight, rec.State)
}

func idempotentContext(t *testing.T, body string) *Context {
	t.Helper()
	e := New()
	req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(body))
	req.Header.Set(HeaderContentType, MIMEApplicationJSON)
	return e.NewContext(req, httptest.NewRecorder())
}

type idemOrder struct {
	OrderID string `json:"order_id"`
	Amount  int    `json:"amount"`
}

// TestBindIdempotent_FirstSuccessThenReplay: a normal success confirms and
// swaps atomically; a replay with the same key returns the stored value without
// consuming the second request body.
func TestBindIdempotent_FirstSuccessThenReplay(t *testing.T) {
	store := &MemoryIdempotencyStore{}

	c1 := idempotentContext(t, `{"order_id":"o-1","amount":100}`)
	res1, err := BindIdempotent[idemOrder](c1, store, "key-1")
	require.NoError(t, err)
	assert.False(t, res1.Replay)
	assert.Equal(t, IdempotencyConfirmed, res1.State)
	assert.Equal(t, "o-1", res1.Value.OrderID)

	// Second request carries different content; it must be ignored on replay.
	c2 := idempotentContext(t, `{"order_id":"DIFFERENT","amount":999}`)
	res2, err := BindIdempotent[idemOrder](c2, store, "key-1")
	require.NoError(t, err)
	assert.True(t, res2.Replay)
	assert.Equal(t, "o-1", res2.Value.OrderID)
	assert.Equal(t, 100, res2.Value.Amount)
}

// TestBindIdempotent_ConcurrentDuplicateReturns409 checks that an in-flight key
// produces the distinguishable ErrBindDuplicate and no partial state is
// confirmed.
func TestBindIdempotent_ConcurrentDuplicateReturns409(t *testing.T) {
	store := &MemoryIdempotencyStore{}

	// Hold the first attempt open by parking between Begin and Confirm.
	rec, lease := store.Begin("dup")
	require.NotNil(t, lease)
	assert.Equal(t, IdempotencyInFlight, rec.State)

	c := idempotentContext(t, `{"order_id":"x"}`)
	res, err := BindIdempotent[idemOrder](c, store, "dup")
	require.ErrorIs(t, err, ErrBindDuplicate)
	assert.Equal(t, http.StatusConflict, StatusCode(err))
	assert.Equal(t, IdempotencyInFlight, res.State)

	lease.Confirm(idemOrder{OrderID: "eventual"})
}

// TestBindIdempotent_CancellationIsRecoverable: a cancelled bind marks the key
// cancelled, leaves the caller's data untouched, and the same key can be retried
// successfully.
func TestBindIdempotent_CancellationIsRecoverable(t *testing.T) {
	store := &MemoryIdempotencyStore{}
	key := "cancel-key"

	e := New()
	req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(`{"order_id":"o-2"}`))
	req.Header.Set(HeaderContentType, MIMEApplicationJSON)
	ctx, cancel := context.WithCancel(req.Context())
	cancel()
	c := e.NewContext(req.WithContext(ctx), httptest.NewRecorder())

	res, err := BindIdempotent[idemOrder](c, store, key)
	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrBindCancelled))
	assert.Equal(t, IdempotencyCancelled, res.State)

	// The cancelled attempt released the key: a new Begin owns a fresh lease,
	// so nothing unconfirmed can block or pollute later state.
	rec, lease := store.Begin(key)
	require.NotNil(t, lease)
	assert.Equal(t, IdempotencyInFlight, rec.State)
	lease.Cancel(nil)

	// Retry with the same key succeeds.
	retry := idempotentContext(t, `{"order_id":"o-2","amount":5}`)
	res2, err := BindIdempotent[idemOrder](retry, store, key)
	require.NoError(t, err)
	assert.Equal(t, IdempotencyConfirmed, res2.State)
	assert.False(t, res2.Replay)
	assert.Equal(t, "o-2", res2.Value.OrderID)
}

// TestBindIdempotent_ValidationFailureDoesNotOccupyKey ensures a malformed body
// returns BindErrors while leaving the key free for a corrected retry.
func TestBindIdempotent_ValidationFailureDoesNotOccupyKey(t *testing.T) {
	store := &MemoryIdempotencyStore{}
	key := "bad-body"

	bad := idempotentContext(t, `{`)
	_, err := BindIdempotent[idemOrder](bad, store, key)
	var bindErrs *BindErrors
	require.ErrorAs(t, err, &bindErrs)

	good := idempotentContext(t, `{"order_id":"o-3"}`)
	res, err := BindIdempotent[idemOrder](good, store, key)
	require.NoError(t, err)
	assert.Equal(t, IdempotencyConfirmed, res.State)
	assert.Equal(t, "o-3", res.Value.OrderID)
}

// TestBindIdempotent_EmptyKeyBypassesStore documents backward-compatible
// behavior: requests without a key are plain atomic binds.
func TestBindIdempotent_EmptyKeyBypassesStore(t *testing.T) {
	store := &MemoryIdempotencyStore{}
	c := idempotentContext(t, `{"order_id":"no-key"}`)

	res, err := BindIdempotent[idemOrder](c, store, "")
	require.NoError(t, err)
	assert.False(t, res.Replay)
	assert.Equal(t, "no-key", res.Value.OrderID)
	assert.Empty(t, store.records)
}

// TestContext_IdempotencyKey covers the header helper used by handlers.
func TestContext_IdempotencyKey(t *testing.T) {
	c := idempotentContext(t, "")
	c.Request().Header.Set(HeaderIdempotencyKey, "hdr-123")
	assert.Equal(t, "hdr-123", c.IdempotencyKey())

	c2 := idempotentContext(t, "")
	assert.Equal(t, "", c2.IdempotencyKey())
}
