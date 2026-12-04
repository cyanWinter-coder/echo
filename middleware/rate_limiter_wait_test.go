// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2026 LabStack LLC and Echo contributors

package middleware

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// waitBothStore implements AllowContext and WaitContext; the middleware must
// prefer WaitContext when the store offers it.
type waitBothStore struct {
	allowCtxCalled bool
	waitCtxCalled  bool
	allow          bool
}

func (s *waitBothStore) Allow(identifier string) (bool, error) { return s.allow, nil }

func (s *waitBothStore) AllowContext(c *echo.Context, identifier string) (bool, error) {
	s.allowCtxCalled = true
	return s.allow, nil
}

func (s *waitBothStore) WaitContext(c *echo.Context, identifier string) (bool, error) {
	s.waitCtxCalled = true
	return s.allow, nil
}

func TestRateLimiter_storeWaitContextIsPreferred(t *testing.T) {
	e := echo.New()
	store := &waitBothStore{allow: true}
	mw := RateLimiterWithConfig(RateLimiterConfig{
		Store:               store,
		IdentifierExtractor: func(c *echo.Context) (string, error) { return "id", nil },
	})
	handler := mw(func(c *echo.Context) error { return c.String(http.StatusOK, "ok") })

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	assert.NoError(t, handler(e.NewContext(req, rec)))
	assert.True(t, store.waitCtxCalled, "WaitContext should be called when implemented")
	assert.False(t, store.allowCtxCalled, "AllowContext should not be called when WaitContext is implemented")
}

// A request that arrives while the bucket is empty waits (up to MaxWait) for the
// next token and then reaches the handler.
func TestRateLimiterMemoryStore_WaitContextWaitsForPermit(t *testing.T) {
	// 40 req/s => a token every 25ms; burst 1 is consumed by the first request.
	store := NewRateLimiterMemoryStoreWithConfig(RateLimiterMemoryStoreConfig{Rate: 40, Burst: 1, MaxWait: 2 * time.Second})
	e := echo.New()
	var handlerCalls atomic.Int32
	e.Use(RateLimiterWithConfig(RateLimiterConfig{
		Store:               store,
		IdentifierExtractor: func(c *echo.Context) (string, error) { return "id", nil },
	}))
	e.GET("/", func(c *echo.Context) error {
		handlerCalls.Add(1)
		return c.String(http.StatusOK, "ok")
	})

	do := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)
		return rec
	}

	rec := do()
	require.Equal(t, http.StatusOK, rec.Code)

	start := time.Now()
	rec = do()
	elapsed := time.Since(start)
	require.Equal(t, http.StatusOK, rec.Code, "second request should wait for a permit instead of being denied")
	assert.GreaterOrEqual(t, elapsed, 10*time.Millisecond, "second request should have waited for token replenishment")
	assert.Equal(t, "1", rec.Header().Get(HeaderXRateLimitLimit))
	assert.Equal(t, int32(2), handlerCalls.Load())
}

// When no permit becomes available within MaxWait the request is denied with the
// usual 429 semantics and the handler is not called.
func TestRateLimiterMemoryStore_WaitContextMaxWaitExceededDenies(t *testing.T) {
	// 0.5 req/s => a token every 2s, far beyond the 50ms wait budget.
	store := NewRateLimiterMemoryStoreWithConfig(RateLimiterMemoryStoreConfig{Rate: 0.5, Burst: 1, MaxWait: 50 * time.Millisecond})
	e := echo.New()
	var handlerCalls atomic.Int32
	e.Use(RateLimiterWithConfig(RateLimiterConfig{
		Store:               store,
		IdentifierExtractor: func(c *echo.Context) (string, error) { return "id", nil },
	}))
	e.GET("/", func(c *echo.Context) error {
		handlerCalls.Add(1)
		return c.String(http.StatusOK, "ok")
	})

	do := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)
		return rec
	}

	require.Equal(t, http.StatusOK, do().Code)
	rec := do()
	assert.Equal(t, http.StatusTooManyRequests, rec.Code)
	assert.NotEmpty(t, rec.Header().Get(echo.HeaderRetryAfter))
	assert.Equal(t, int32(1), handlerCalls.Load(), "denied request must not reach the handler")
}

// A request whose context times out while waiting for a permit releases the
// reservation and never reaches the handler. Repeated timeouts must not
// accumulate negative tokens (permits) in the limiter.
func TestRateLimiterMemoryStore_WaitContextRequestTimeoutReleasesPermit(t *testing.T) {
	// 0.5 req/s => after the burst is consumed the next token is 2s away, well
	// past the request deadline used below.
	store := NewRateLimiterMemoryStoreWithConfig(RateLimiterMemoryStoreConfig{Rate: 0.5, Burst: 1, MaxWait: 30 * time.Second})
	e := echo.New()
	var handlerCalls atomic.Int32
	mw := RateLimiterWithConfig(RateLimiterConfig{
		Store:               store,
		IdentifierExtractor: func(c *echo.Context) (string, error) { return "id", nil },
	})
	handler := mw(func(c *echo.Context) error {
		handlerCalls.Add(1)
		return c.String(http.StatusOK, "ok")
	})

	// First request consumes the only token.
	rec := httptest.NewRecorder()
	require.NoError(t, handler(e.NewContext(httptest.NewRequest(http.MethodGet, "/", nil), rec)))
	require.Equal(t, http.StatusOK, rec.Code)

	// Subsequent requests wait for a permit but their context times out first.
	for i := 0; i < 5; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
		req := httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx)
		err := handler(e.NewContext(req, httptest.NewRecorder()))
		cancel()
		require.Error(t, err)
		assert.True(t, errors.Is(err, context.DeadlineExceeded), "expected deadline exceeded, got: %v", err)
	}
	assert.Equal(t, int32(1), handlerCalls.Load(), "timed-out requests must not reach the handler")

	// The reservations of the timed-out requests were released: the bucket is
	// empty (the first request consumed it) but not dragged negative by the
	// canceled waits.
	tokens := store.visitors["id"].Limiter.Tokens()
	assert.Greater(t, tokens, -0.0001, "canceled waits must release their permits, tokens: %v", tokens)
}

// Stacked with ContextTimeout, a request that times out while waiting for a
// permit produces the timeout status code (503) and does not call the handler.
func TestRateLimiter_ContextTimeoutStackReleasesWait(t *testing.T) {
	store := NewRateLimiterMemoryStoreWithConfig(RateLimiterMemoryStoreConfig{Rate: 0.5, Burst: 1, MaxWait: 30 * time.Second})
	e := echo.New()
	var handlerCalls atomic.Int32
	e.Use(ContextTimeout(50 * time.Millisecond))
	e.Use(RateLimiterWithConfig(RateLimiterConfig{
		Store:               store,
		IdentifierExtractor: func(c *echo.Context) (string, error) { return "id", nil },
	}))
	e.GET("/", func(c *echo.Context) error {
		handlerCalls.Add(1)
		return c.String(http.StatusOK, "ok")
	})

	do := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)
		return rec
	}

	require.Equal(t, http.StatusOK, do().Code)
	rec := do()
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code, "request timing out while waiting for a permit gets the timeout status")
	assert.Equal(t, int32(1), handlerCalls.Load())
}

// Even a store that allows immediately must not let a request through when the
// request context is already done: the handler is skipped and the context error
// is returned for upstream middleware to translate.
func TestRateLimiter_doesNotCallHandlerWhenRequestContextDone(t *testing.T) {
	e := echo.New()
	store := &ctxAwareStore{allow: true}
	mw := RateLimiterWithConfig(RateLimiterConfig{
		Store:               store,
		IdentifierExtractor: func(c *echo.Context) (string, error) { return "id", nil },
	})
	var handlerCalls atomic.Int32
	handler := mw(func(c *echo.Context) error {
		handlerCalls.Add(1)
		return c.String(http.StatusOK, "ok")
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx)
	err := handler(e.NewContext(req, httptest.NewRecorder()))
	require.Error(t, err)
	assert.True(t, errors.Is(err, context.Canceled), "expected context canceled, got: %v", err)
	assert.Equal(t, int32(0), handlerCalls.Load())
}

// Without MaxWait the store keeps its previous non-blocking behavior: immediate
// denial with X-RateLimit-* headers, no waiting.
func TestRateLimiterMemoryStore_WaitContextZeroMaxWaitIsNonBlocking(t *testing.T) {
	store := NewRateLimiterMemoryStoreWithConfig(RateLimiterMemoryStoreConfig{Rate: 0.5, Burst: 1})
	e := echo.New()
	e.Use(RateLimiterWithConfig(RateLimiterConfig{
		Store:               store,
		IdentifierExtractor: func(c *echo.Context) (string, error) { return "id", nil },
	}))
	e.GET("/", func(c *echo.Context) error { return c.String(http.StatusOK, "ok") })

	do := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)
		return rec
	}

	require.Equal(t, http.StatusOK, do().Code)
	start := time.Now()
	rec := do()
	assert.Equal(t, http.StatusTooManyRequests, rec.Code)
	assert.Less(t, time.Since(start), 500*time.Millisecond, "without MaxWait the denial must be immediate")
	assert.Equal(t, "1", rec.Header().Get(HeaderXRateLimitLimit))
	assert.Equal(t, "0", rec.Header().Get(HeaderXRateLimitRemaining))
}

// Forged forwarding headers must not mint new rate-limit identities: the
// effective client identity is computed once from the explicitly trusted proxy
// chain, and invalid forwarded data makes the whole chain untrusted instead of
// being guessed.
func TestRateLimiter_forgedForwardingHeadersDoNotMintIdentities(t *testing.T) {
	newEcho := func() *echo.Echo {
		e := echo.New()
		e.IPExtractor = echo.ExtractIPFromXFFHeader()
		// 0.5 req/s, burst 1: the second request for the same identity is denied.
		e.Use(RateLimiter(NewRateLimiterMemoryStoreWithConfig(RateLimiterMemoryStoreConfig{Rate: 0.5, Burst: 1})))
		e.GET("/", func(c *echo.Context) error { return c.String(http.StatusOK, "ok") })
		return e
	}
	do := func(e *echo.Echo, remoteAddr, xff string) int {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.RemoteAddr = remoteAddr
		if xff != "" {
			req.Header.Set(echo.HeaderXForwardedFor, xff)
		}
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)
		return rec.Code
	}

	t.Run("untrusted direct peer ignores XFF", func(t *testing.T) {
		e := newEcho()
		// The peer is a public address that is not trusted: XFF is ignored and the
		// identity is the direct peer, no matter what the client claims.
		assert.Equal(t, http.StatusOK, do(e, "203.0.113.1:1234", "9.9.9.9"))
		assert.Equal(t, http.StatusTooManyRequests, do(e, "203.0.113.1:1234", "8.8.8.8"))
	})

	t.Run("trusted proxy chain pins identity to the untrusted hop", func(t *testing.T) {
		e := newEcho()
		// 10.0.0.1 is a trusted (private) proxy. The nearest untrusted IP from the
		// right is the identity; values further left (client-controlled) are ignored.
		assert.Equal(t, http.StatusOK, do(e, "10.0.0.1:1234", "9.9.9.9, 198.51.100.7"))
		assert.Equal(t, http.StatusTooManyRequests, do(e, "10.0.0.1:1234", "1.1.1.1, 198.51.100.7"))
	})

	t.Run("invalid forwarded data distrusts the whole chain", func(t *testing.T) {
		e := newEcho()
		// An unparseable entry inside the trusted (right-most) part of the chain
		// invalidates the entire chain: the identity falls back to the direct peer
		// instead of guessing one of the remaining values.
		assert.Equal(t, http.StatusOK, do(e, "10.0.0.2:1234", "198.51.100.9, garbage"))
		assert.Equal(t, http.StatusTooManyRequests, do(e, "10.0.0.2:1234", "198.51.100.10, also-garbage"))
	})

	t.Run("client controlled noise left of the appended hop is ignored", func(t *testing.T) {
		e := newEcho()
		// The trusted proxy 10.0.0.3 appended 198.51.100.11 (its direct peer). Values
		// further left are client-controlled and never become the identity.
		assert.Equal(t, http.StatusOK, do(e, "10.0.0.3:1234", "garbage, 198.51.100.11"))
		assert.Equal(t, http.StatusTooManyRequests, do(e, "10.0.0.3:1234", "different-garbage, 198.51.100.11"))
	})
}
