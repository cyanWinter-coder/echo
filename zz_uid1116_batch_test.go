// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// zz1116BodyHandler returns a handler writing the given body with 200.
func zz1116BodyHandler(body string) HandlerFunc {
	return func(c *Context) error {
		return c.String(http.StatusOK, body)
	}
}

// zz1116Do performs an in-process request against e and returns status/body.
func zz1116Do(t *testing.T, e *Echo, method, target, host string) (int, string) {
	t.Helper()
	req := httptest.NewRequest(method, target, nil)
	if host != "" {
		req.Host = host
	}
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	return rec.Code, rec.Body.String()
}

func zz1116ConflictKind(t *testing.T, err error) RouteConflictKind {
	t.Helper()
	require.Error(t, err)
	var addErr *AddRouteError
	require.ErrorAs(t, err, &addErr, "expected *AddRouteError, got %T: %v", err, err)
	var conflict *RouteConflictError
	require.ErrorAs(t, err, &conflict, "expected *RouteConflictError, got %T: %v", err, err)
	return conflict.Kind
}

func TestUID1116_BatchAddRoutesPublishesAllAtOnce(t *testing.T) {
	r := NewRouter(RouterConfig{})
	ris, err := r.AddRoutes([]Route{
		{Method: http.MethodGet, Path: "/static", Handler: zz1116BodyHandler("static")},
		{Method: http.MethodGet, Path: "/users/:id", Handler: func(c *Context) error {
			return c.String(http.StatusOK, "user="+c.Param("id"))
		}},
		{Method: http.MethodGet, Path: "/files/*", Handler: zz1116BodyHandler("files")},
		{Method: http.MethodPost, Path: "/users/:id/posts/:pid", Handler: zz1116BodyHandler("post")},
	})
	require.NoError(t, err)
	assert.Len(t, ris, 4)
	assert.Len(t, r.Routes(), 4)

	e := New()
	e.router = r
	status, body := zz1116Do(t, e, http.MethodGet, "/static", "")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "static", body)
	status, body = zz1116Do(t, e, http.MethodGet, "/users/42", "")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "user=42", body)
	status, body = zz1116Do(t, e, http.MethodGet, "/files/a/b/c", "")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "files", body)
	status, _ = zz1116Do(t, e, http.MethodPost, "/users/7/posts/9", "")
	assert.Equal(t, http.StatusOK, status)
}

func TestUID1116_BatchFailureLeavesPreviousSnapshotIntact(t *testing.T) {
	r := NewRouter(RouterConfig{})
	_, err := r.Add(Route{Method: http.MethodGet, Path: "/users/:id", Handler: zz1116BodyHandler("old")})
	require.NoError(t, err)
	before := r.Routes()
	require.Len(t, before, 1)

	// Index 2 is malformed (empty parameter name); the whole batch must be rejected.
	batch := []Route{
		{Method: http.MethodGet, Path: "/new/a", Handler: zz1116BodyHandler("a")},
		{Method: http.MethodGet, Path: "/new/b/:id", Handler: zz1116BodyHandler("b")},
		{Method: http.MethodGet, Path: "/users/:/files", Handler: zz1116BodyHandler("bad")},
	}
	_, err = r.AddRoutes(batch)
	require.Error(t, err)
	var addErr *AddRouteError
	require.ErrorAs(t, err, &addErr)
	assert.Equal(t, http.MethodGet, addErr.Method)
	assert.Contains(t, err.Error(), "parameter name is empty")

	// Published table is exactly the previous generation: no batch route, old route present.
	after := r.Routes()
	assert.Equal(t, before, after)
	assert.Len(t, after, 1)

	e := New()
	e.router = r
	status, body := zz1116Do(t, e, http.MethodGet, "/users/42", "")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "old", body)
	status, _ = zz1116Do(t, e, http.MethodGet, "/new/a", "")
	assert.Equal(t, http.StatusNotFound, status)

	// A valid batch afterwards still publishes and serves.
	ris, err := r.AddRoutes([]Route{
		{Method: http.MethodGet, Path: "/new/a", Handler: zz1116BodyHandler("a")},
	})
	require.NoError(t, err)
	assert.Len(t, ris, 1)
	status, body = zz1116Do(t, e, http.MethodGet, "/new/a", "")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "a", body)
}

func TestUID1116_BatchDuplicateWithinBatchIsStableConflict(t *testing.T) {
	r := NewRouter(RouterConfig{AllowOverwritingRoute: false})
	_, err := r.AddRoutes([]Route{
		{Method: http.MethodGet, Path: "/x", Handler: zz1116BodyHandler("1")},
		{Method: http.MethodGet, Path: "/x", Handler: zz1116BodyHandler("2")},
	})
	require.Error(t, err)
	assert.Equal(t, RouteConflictDuplicate, zz1116ConflictKind(t, err))
	assert.ErrorIs(t, err, ErrRouteConflict)
	assert.Len(t, r.Routes(), 0, "failed batch must not register anything")

	// Same conflict against an existing route.
	_, err = r.Add(Route{Method: http.MethodGet, Path: "/x", Handler: zz1116BodyHandler("old")})
	require.NoError(t, err)
	_, err = r.AddRoutes([]Route{
		{Method: http.MethodGet, Path: "/y", Handler: zz1116BodyHandler("y")},
		{Method: http.MethodGet, Path: "/x", Handler: zz1116BodyHandler("new")},
	})
	require.Error(t, err)
	assert.Equal(t, RouteConflictDuplicate, zz1116ConflictKind(t, err))
	assert.Len(t, r.Routes(), 1)
}

func TestUID1116_BatchParameterNameConflict(t *testing.T) {
	r := NewRouter(RouterConfig{})
	_, err := r.Add(Route{Method: http.MethodGet, Path: "/users/:id", Handler: zz1116BodyHandler("id")})
	require.NoError(t, err)

	// Same method + same tree slot, different param name: would shadow the existing route.
	_, err = r.AddRoutes([]Route{
		{Method: http.MethodGet, Path: "/users/:name", Handler: zz1116BodyHandler("name")},
	})
	require.Error(t, err)
	assert.Equal(t, RouteConflictParameter, zz1116ConflictKind(t, err))
	assert.Len(t, r.Routes(), 1, "conflicting batch must not be published")

	// The existing route still binds its own parameter name.
	e := New()
	e.router = r
	status, body := zz1116Do(t, e, http.MethodGet, "/users/ada", "")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "id", body)

	// Within-batch parameter collision is rejected too.
	_, err = r.AddRoutes([]Route{
		{Method: http.MethodGet, Path: "/p/:a", Handler: zz1116BodyHandler("a")},
		{Method: http.MethodGet, Path: "/p/:b", Handler: zz1116BodyHandler("b")},
	})
	require.Error(t, err)
	assert.Equal(t, RouteConflictParameter, zz1116ConflictKind(t, err))
}

func TestUID1116_BatchMiddlewareAndHostValidation(t *testing.T) {
	r := NewRouter(RouterConfig{})

	_, err := r.AddRoutes([]Route{
		{Method: http.MethodGet, Path: "/mw", Handler: zz1116BodyHandler("ok"), Middlewares: []MiddlewareFunc{nil}},
	})
	require.Error(t, err)
	assert.Equal(t, RouteConflictMiddleware, zz1116ConflictKind(t, err))

	_, err = r.AddRoutes([]Route{
		{Method: http.MethodGet, Path: "/h", Host: "bad host/with-slash", Handler: zz1116BodyHandler("h")},
	})
	require.Error(t, err)
	assert.Equal(t, RouteConflictHost, zz1116ConflictKind(t, err))
	assert.Empty(t, r.Routes())
}

func TestUID1116_HostScopedTablesAndDefaultFallback(t *testing.T) {
	r := NewRouter(RouterConfig{})
	_, err := r.AddRoutes([]Route{
		{Method: http.MethodGet, Path: "/h", Host: "a.example", Handler: zz1116BodyHandler("host-a")},
		{Method: http.MethodGet, Path: "/h", Host: "b.example", Handler: zz1116BodyHandler("host-b")},
		{Method: http.MethodGet, Path: "/h", Handler: zz1116BodyHandler("default")},
	})
	require.NoError(t, err)

	e := New()
	e.router = r
	status, body := zz1116Do(t, e, http.MethodGet, "/h", "a.example")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "host-a", body)
	status, body = zz1116Do(t, e, http.MethodGet, "/h", "b.example")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "host-b", body)
	// Unknown host scope falls back to the default table (default-host behavior).
	status, body = zz1116Do(t, e, http.MethodGet, "/h", "c.example")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "default", body)
	// Empty Host header also uses the default table.
	status, body = zz1116Do(t, e, http.MethodGet, "/h", "")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "default", body)
}

func TestUID1116_CompatibilityStaticParamPriorityAnd405(t *testing.T) {
	e := New()
	_, err := e.AddRoutes([]Route{
		{Method: http.MethodGet, Path: "/users/me", Handler: zz1116BodyHandler("static-me")},
		{Method: http.MethodGet, Path: "/users/:id", Handler: func(c *Context) error {
			return c.String(http.StatusOK, "param-"+c.Param("id"))
		}},
		{Method: http.MethodGet, Path: "/users/:id/posts/:pid", Handler: zz1116BodyHandler("nested")},
	})
	require.NoError(t, err)

	// Static segment wins over the param at the same position.
	status, body := zz1116Do(t, e, http.MethodGet, "/users/me", "")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "static-me", body)
	status, body = zz1116Do(t, e, http.MethodGet, "/users/42", "")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "param-42", body)
	status, body = zz1116Do(t, e, http.MethodGet, "/users/42/posts/9", "")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "nested", body)

	// Method mismatch still yields 405 with Allow; OPTIONS is auto-answered 204.
	req := httptest.NewRequest(http.MethodPost, "/users/42", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusMethodNotAllowed, rec.Code)
	assert.Contains(t, rec.Header().Get(HeaderAllow), http.MethodGet)

	req = httptest.NewRequest(http.MethodOptions, "/users/42", nil)
	rec = httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusNoContent, rec.Code)
	assert.Contains(t, rec.Header().Get(HeaderAllow), http.MethodGet)
}

func TestUID1116_ConcurrentBatchesExactlyOneWinner(t *testing.T) {
	router := NewConcurrentRouter(NewRouter(RouterConfig{AllowOverwritingRoute: false}))
	e := NewWithConfig(Config{Router: router})
	br, ok := router.(BatchRouter)
	require.True(t, ok)

	const goroutines = 8
	var wg sync.WaitGroup
	var success, conflicts, unexpected atomic.Int64
	start := make(chan struct{})

	for g := range goroutines {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-start
			routes := []Route{
				{Method: http.MethodGet, Path: "/contested/winner", Handler: handlerFunc},
				{Method: http.MethodGet, Path: fmt.Sprintf("/group/%d/a", g), Handler: handlerFunc},
				{Method: http.MethodGet, Path: fmt.Sprintf("/group/%d/b", g), Handler: handlerFunc},
			}
			_, err := br.AddRoutes(routes)
			switch {
			case err == nil:
				success.Add(1)
			default:
				var conflict *RouteConflictError
				if errors.As(err, &conflict) {
					conflicts.Add(1)
				} else {
					unexpected.Add(1)
					t.Errorf("unexpected batch error: %v", err)
				}
			}
		}(g)
	}
	close(start)
	wg.Wait()

	assert.Equal(t, int64(1), success.Load(), "exactly one complete batch may win")
	assert.Equal(t, int64(goroutines-1), conflicts.Load(), "losers get stable conflict info")
	assert.Equal(t, int64(0), unexpected.Load())

	all := e.Router().Routes()
	require.Len(t, all, 3, "only the winning batch's three routes are published")
	paths := map[string]bool{}
	var groupG int = -1
	for _, rr := range all {
		paths[rr.Path] = true
		if len(rr.Path) > 7 && rr.Path[:7] == "/group/" {
			var g int
			_, _ = fmt.Sscanf(rr.Path, "/group/%d/", &g)
			if groupG == -1 {
				groupG = g
			} else {
				assert.Equal(t, groupG, g, "both group routes must belong to the winner")
			}
		}
	}
	assert.True(t, paths["/contested/winner"])
	assert.True(t, paths[fmt.Sprintf("/group/%d/a", groupG)])
	assert.True(t, paths[fmt.Sprintf("/group/%d/b", groupG)])

	// Winner routes are served; loser-private paths do not exist.
	status, _ := zz1116Do(t, e, http.MethodGet, "/contested/winner", "")
	assert.Equal(t, http.StatusOK, status)
}

func TestUID1116_ConcurrentTrafficNeverObservesHalfState(t *testing.T) {
	e := NewWithConfig(Config{Router: NewConcurrentRouter(NewRouter(RouterConfig{}))})
	_, err := e.AddRoutes([]Route{
		{Method: http.MethodGet, Path: "/users/:id", Handler: handlerFunc},
		{Method: http.MethodGet, Path: "/users/:id/posts/:pid", Handler: handlerFunc},
		{Method: http.MethodGet, Path: "/static/*", Handler: handlerFunc},
	})
	require.NoError(t, err)

	var wg sync.WaitGroup
	var ok404, broken atomic.Int64

	// Readers hammer both matched and unknown paths through the production ServeHTTP path.
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			targets := []string{"/users/1", "/users/1/posts/2", "/static/a/b/c", "/missing"}
			for range 120 {
				for _, target := range targets {
					req := httptest.NewRequest(http.MethodGet, target, nil)
					rec := httptest.NewRecorder()
					e.ServeHTTP(rec, req)
					switch rec.Code {
					case http.StatusOK:
						ok404.Add(1)
					case http.StatusNotFound:
						ok404.Add(1)
					default:
						broken.Add(1)
						t.Errorf("unexpected status %d for %s", rec.Code, target)
					}
				}
			}
		}()
	}

	// Writers publish valid generations and interleaved invalid batches that must fail cleanly.
	for g := range 4 {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for j := range 40 {
				path := fmt.Sprintf("/dynamic/%d/%d/:item", g, j)
				if _, err := e.AddRoutes([]Route{{Method: http.MethodPost, Path: path, Handler: handlerFunc}}); err != nil {
					broken.Add(1)
					t.Errorf("valid batch failed: %v", err)
				}
				if j%3 == 0 {
					if _, err := e.AddRoutes([]Route{{Method: http.MethodPost, Path: "/broken/:/x", Handler: handlerFunc}}); err == nil {
						broken.Add(1)
						t.Error("invalid batch unexpectedly succeeded")
					}
				}
				if j%5 == 0 {
					_ = e.Router().Remove(http.MethodPost, path)
				}
			}
		}(g)
	}
	wg.Wait()

	assert.Equal(t, int64(0), broken.Load(), "no request or registration may break")
	assert.Greater(t, ok404.Load(), int64(0))
}

func TestUID1116_BatchContextCancellationPublishesNothing(t *testing.T) {
	e := NewWithConfig(Config{Router: NewRouter(RouterConfig{})})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	routes := []Route{{Method: http.MethodGet, Path: "/canceled/a", Handler: zz1116BodyHandler("a")}}
	_, err := e.RegisterRoutes(ctx, routes)
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, e.Router().Routes())

	// The same batch with a live context succeeds: cancellation left no half state.
	ris, err := e.RegisterRoutes(context.Background(), routes)
	require.NoError(t, err)
	assert.Len(t, ris, 1)
	status, body := zz1116Do(t, e, http.MethodGet, "/canceled/a", "")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "a", body)
}

func TestUID1116_IdempotentKeyReplayAndConcurrentDuplicate(t *testing.T) {
	e := NewWithConfig(Config{Router: NewRouter(RouterConfig{AllowOverwritingRoute: false})})
	batch := RouteBatch{
		Key: "key-1",
		Routes: []Route{
			{Method: http.MethodGet, Path: "/idem/x", Handler: zz1116BodyHandler("x")},
		},
	}

	// First call wins and is recorded.
	res, err := e.RegisterRouteBatch(context.Background(), batch)
	require.NoError(t, err)
	assert.False(t, res.Replayed)
	assert.Len(t, res.Routes, 1)

	// Repeated call with the same key replays the stored result without re-registering.
	res2, err := e.RegisterRouteBatch(context.Background(), batch)
	require.NoError(t, err)
	assert.True(t, res2.Replayed)
	assert.Len(t, res2.Routes, 1)
	assert.Len(t, e.Router().Routes(), 1)

	// Concurrent same-key calls on a fresh key: one batch wins; active contenders receive the
	// stable duplicate-operation conflict; late contenders may replay the confirmed record.
	concurrentBatch := RouteBatch{
		Key: "key-concurrent",
		Routes: []Route{
			{Method: http.MethodGet, Path: "/idem/concurrent", Handler: zz1116BodyHandler("c")},
		},
	}
	const n = 8
	var wg sync.WaitGroup
	var nilErrs, dupConflicts, otherErrs atomic.Int64
	start := make(chan struct{})
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			res, err := e.RegisterRouteBatch(context.Background(), concurrentBatch)
			switch {
			case err == nil:
				nilErrs.Add(1)
				if res.Replayed {
					// a late comer replayed the winner's record
				}
			default:
				var conflict *RouteConflictError
				if errors.As(err, &conflict) && conflict.Kind == RouteConflictDuplicateOperation {
					dupConflicts.Add(1)
				} else {
					otherErrs.Add(1)
					t.Errorf("unexpected error: %v", err)
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	assert.Equal(t, int64(0), otherErrs.Load())
	assert.GreaterOrEqual(t, nilErrs.Load(), int64(1), "at least one call completes the batch")
	assert.Equal(t, int64(n), nilErrs.Load()+dupConflicts.Load())
	// Exactly one route for the key's path exists regardless of replay/conflict outcomes.
	var idemCount int
	for _, rr := range e.Router().Routes() {
		if rr.Path == "/idem/concurrent" {
			idemCount++
		}
	}
	assert.Equal(t, 1, idemCount)
	// A subsequent sequential call replays the stored outcome.
	resReplay, err := e.RegisterRouteBatch(context.Background(), concurrentBatch)
	require.NoError(t, err)
	assert.True(t, resReplay.Replayed)
	assert.Len(t, resReplay.Routes, 1)

	// A failed keyed batch releases the key: retry with a valid batch under the same key succeeds.
	bad := RouteBatch{Key: "key-bad", Routes: []Route{
		{Method: http.MethodGet, Path: "/bad/:/x", Handler: zz1116BodyHandler("bad")},
	}}
	_, err = e.RegisterRouteBatch(context.Background(), bad)
	require.Error(t, err)
	good := RouteBatch{Key: "key-bad", Routes: []Route{
		{Method: http.MethodGet, Path: "/retry/ok", Handler: zz1116BodyHandler("ok")},
	}}
	res3, err := e.RegisterRouteBatch(context.Background(), good)
	require.NoError(t, err)
	assert.False(t, res3.Replayed)
	status, body := zz1116Do(t, e, http.MethodGet, "/retry/ok", "")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "ok", body)
}

func TestUID1116_GroupAddRoutesAppliesPrefixAndMiddlewareAtomically(t *testing.T) {
	e := New()
	groupMW := MiddlewareFunc(func(next HandlerFunc) HandlerFunc {
		return func(c *Context) error {
			c.Response().Header().Set("X-Group-Mw", "yes")
			return next(c)
		}
	})
	g := e.Group("/api", groupMW)

	// A conflict anywhere rejects the whole group batch: the first route must not appear.
	_, err := g.AddRoutes([]Route{
		{Method: http.MethodGet, Path: "/a", Handler: zz1116BodyHandler("a")},
		{Method: http.MethodGet, Path: "/bad/:/x", Handler: zz1116BodyHandler("bad")},
	})
	require.Error(t, err)
	status, _ := zz1116Do(t, e, http.MethodGet, "/api/a", "")
	assert.Equal(t, http.StatusNotFound, status)

	// Successful batch gets prefix and group middleware on every route.
	ris, err := g.AddRoutes([]Route{
		{Method: http.MethodGet, Path: "/a", Handler: zz1116BodyHandler("a")},
		{Method: http.MethodGet, Path: "/b/:id", Handler: func(c *Context) error {
			return c.String(http.StatusOK, "b="+c.Param("id"))
		}},
	})
	require.NoError(t, err)
	assert.Len(t, ris, 2)

	req := httptest.NewRequest(http.MethodGet, "/api/a", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "a", rec.Body.String())
	assert.Equal(t, "yes", rec.Header().Get("X-Group-Mw"))

	status, body := zz1116Do(t, e, http.MethodGet, "/api/b/7", "")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "b=7", body)
}

func TestUID1116_VirtualHostRegistryAtomicBatchAndDispatch(t *testing.T) {
	reg := NewVirtualHostRegistry()

	hostA := New()
	hostA.GET("/", zz1116BodyHandler("host-a"))
	hostB := New()
	hostB.GET("/", zz1116BodyHandler("host-b"))

	require.NoError(t, reg.RegisterBatch([]VirtualHostEntry{
		{Host: "a.example", Echo: hostA},
		{Host: "b.example", Echo: hostB},
	}, false))
	assert.ElementsMatch(t, []string{"a.example", "b.example"}, reg.Hosts())

	// A conflicting batch (duplicate host) is rejected and the generation is unchanged.
	err := reg.RegisterBatch([]VirtualHostEntry{
		{Host: "a.example", Echo: New()},
		{Host: "c.example", Echo: New()},
	}, false)
	require.Error(t, err)
	var conflict *RouteConflictError
	require.ErrorAs(t, err, &conflict)
	assert.Equal(t, RouteConflictHost, conflict.Kind)
	assert.ElementsMatch(t, []string{"a.example", "b.example"}, reg.Hosts())

	// Overwrite replaces a host atomically.
	hostANew := New()
	hostANew.GET("/", zz1116BodyHandler("host-a-new"))
	require.NoError(t, reg.Register("a.example", hostANew, true))

	// Default routes live on the dispatcher Echo and serve unknown hosts.
	reg.Handler().GET("/", zz1116BodyHandler("default"))

	status, body := zz1116Do(t, reg.Handler(), http.MethodGet, "/", "a.example")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "host-a-new", body)
	status, body = zz1116Do(t, reg.Handler(), http.MethodGet, "/", "b.example")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "host-b", body)
	status, body = zz1116Do(t, reg.Handler(), http.MethodGet, "/", "unknown.example")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "default", body)
}

func TestUID1116_OriginalReproShape_GroupAndVHostRuntimeRegistration(t *testing.T) {
	// The reproduction shape from the task: runtime group batches plus virtual hosts backed by
	// concurrency-safe routers, with requests flowing while registration happens.
	ok := NewWithConfig(Config{Router: NewConcurrentRouter(NewRouter(RouterConfig{}))})
	ok.GET("/", zz1116BodyHandler("ok-root"))
	ok.GET("/foo", zz1116BodyHandler("ok-foo"))

	teapot := NewWithConfig(Config{Router: NewConcurrentRouter(NewRouter(RouterConfig{}))})
	teapot.GET("/", zz1116BodyHandler("teapot-root"))

	vhosts := NewVirtualHostHandler(map[string]*Echo{
		"ok.com":     ok,
		"teapot.com": teapot,
	})
	vhosts.GET("/", zz1116BodyHandler("default-host"))

	// A runtime group batch on the ok vhost with a prefix conflict fails atomically: the good
	// entries in the same batch must not appear.
	_, err := ok.AddRoutes([]Route{
		{Method: http.MethodGet, Path: "/runtime/one", Handler: zz1116BodyHandler("one")},
		{Method: http.MethodGet, Path: "/runtime/:/two", Handler: zz1116BodyHandler("bad")},
	})
	require.Error(t, err)

	var wg sync.WaitGroup
	var broken atomic.Int64

	// Traffic against all host tables during further registration.
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cases := []struct {
				host, target, wantBody string
				wantStatus             int
			}{
				{"ok.com", "/", "ok-root", http.StatusOK},
				{"ok.com", "/foo", "ok-foo", http.StatusOK},
				{"ok.com", "/runtime/one", "", http.StatusNotFound}, // failed batch never published
				{"teapot.com", "/", "teapot-root", http.StatusOK},
				{"", "/", "default-host", http.StatusOK},
				{"other.com", "/", "default-host", http.StatusOK},
			}
			for range 60 {
				for _, tc := range cases {
					req := httptest.NewRequest(http.MethodGet, tc.target, nil)
					req.Host = tc.host
					rec := httptest.NewRecorder()
					vhosts.ServeHTTP(rec, req)
					if rec.Code != tc.wantStatus || (tc.wantBody != "" && rec.Body.String() != tc.wantBody) {
						broken.Add(1)
						t.Errorf("host=%q target=%s got %d/%q want %d/%q",
							tc.host, tc.target, rec.Code, rec.Body.String(), tc.wantStatus, tc.wantBody)
					}
				}
			}
		}()
	}

	// A valid runtime batch publishes while traffic runs.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := range 30 {
			_, err := ok.AddRoutes([]Route{{
				Method: http.MethodGet, Path: fmt.Sprintf("/runtime/live/%d", j),
				Handler: zz1116BodyHandler("live"),
			}})
			if err != nil {
				broken.Add(1)
			}
		}
	}()
	wg.Wait()
	assert.Equal(t, int64(0), broken.Load())

	// The valid runtime routes are now reachable through the vhost dispatch.
	status, body := zz1116Do(t, vhosts, http.MethodGet, "/runtime/live/7", "ok.com")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "live", body)
	// The failed batch's route is still absent.
	status, _ = zz1116Do(t, vhosts, http.MethodGet, "/runtime/one", "ok.com")
	assert.Equal(t, http.StatusNotFound, status)
}

func TestUID1116_RepeatedFailedAndDuplicateOperationsStayClean(t *testing.T) {
	r := NewRouter(RouterConfig{AllowOverwritingRoute: false})
	failedBatch := []Route{
		{Method: http.MethodGet, Path: "/rep/a", Handler: zz1116BodyHandler("a")},
		{Method: http.MethodGet, Path: "/rep/:/b", Handler: zz1116BodyHandler("bad")},
	}
	for range 5 {
		_, err := r.AddRoutes(failedBatch)
		require.Error(t, err)
		// Syntax validation surfaces as the ordinary *AddRouteError category with position.
		var addErr *AddRouteError
		require.ErrorAs(t, err, &addErr)
		assert.Contains(t, err.Error(), "parameter name is empty")
		assert.Len(t, r.Routes(), 0)
	}

	good := []Route{{Method: http.MethodGet, Path: "/rep/good", Handler: zz1116BodyHandler("good")}}
	for range 3 {
		_, err := r.AddRoutes(good)
		if err != nil {
			// Strict router: the first call wins, repeats are stable duplicates, no half state.
			assert.Equal(t, RouteConflictDuplicate, zz1116ConflictKind(t, err))
		}
	}
	assert.Len(t, r.Routes(), 1)

	// Default Echo router allows overwrite: repeating the same successful batch is stable and
	// keeps exactly one coherent route set.
	e := New()
	for range 3 {
		ris, err := e.AddRoutes(good)
		require.NoError(t, err)
		assert.Len(t, ris, 1)
	}
	// Routes() counts the single method+path once (storeRouteInfo replaces on exact key).
	var count int
	for _, rr := range e.Router().Routes() {
		if rr.Method == http.MethodGet && rr.Path == "/rep/good" {
			count++
		}
	}
	assert.Equal(t, 1, count)
}
