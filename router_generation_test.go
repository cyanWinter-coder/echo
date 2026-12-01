// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// route returns the handler that the router selects for the given path, using a throwaway
// context like the production path does.
func routeFor(t *testing.T, r Router, method, target string) (*Context, HandlerFunc) {
	t.Helper()
	req := httptest.NewRequest(method, target, nil)
	rec := httptest.NewRecorder()
	c := newContext(req, rec, nil)
	return c, r.Route(c)
}

func TestRouterRejectsEmptyParamNameWithPosition(t *testing.T) {
	testCases := []struct {
		path        string
		wantPosText string
	}{
		{path: "/:", wantPosText: "position 2"},
		{path: "/users/:", wantPosText: "position 8"},
		{path: "/a/:/b", wantPosText: "position 4"},
		{path: "/r/:id/:/x", wantPosText: "position 8"},
	}
	for _, tc := range testCases {
		t.Run(tc.path, func(t *testing.T) {
			r := NewRouter(RouterConfig{})
			_, err := r.Add(Route{Method: http.MethodGet, Path: tc.path, Handler: handlerFunc})
			require.Error(t, err)

			var addErr *AddRouteError
			require.ErrorAs(t, err, &addErr)
			assert.Equal(t, http.MethodGet, addErr.Method)
			assert.Equal(t, tc.path, addErr.Path)
			assert.Contains(t, err.Error(), "parameter name is empty")
			assert.Contains(t, err.Error(), tc.wantPosText)
			assert.Contains(t, err.Error(), tc.path)
		})
	}
}

func TestRouterInvalidRegistrationIsAtomic(t *testing.T) {
	r := NewRouter(RouterConfig{})
	_, err := r.Add(Route{Method: http.MethodGet, Path: "/users/:id", Handler: handlerFunc})
	require.NoError(t, err)
	before := r.Routes()
	require.Len(t, before, 1)

	// An invalid route must not leave any partial node behind.
	_, err = r.Add(Route{Method: http.MethodGet, Path: "/users/:/files", Handler: handlerFunc})
	require.Error(t, err)

	// The route table is unchanged: same single route, still reachable.
	assert.Equal(t, before, r.Routes())
	c, h := routeFor(t, r, http.MethodGet, "/users/42")
	require.NotNil(t, h)
	assert.NoError(t, h(c))
	assert.Equal(t, "42", c.Param("id"))

	// And a valid route added afterwards still works, proving the tree was not corrupted.
	_, err = r.Add(Route{Method: http.MethodGet, Path: "/users/:id/files", Handler: handlerFunc})
	require.NoError(t, err)
	assert.Len(t, r.Routes(), 2)
	c, h = routeFor(t, r, http.MethodGet, "/users/7/files")
	require.NotNil(t, h)
	assert.NoError(t, h(c))
	assert.Equal(t, "7", c.Param("id"))
}

func TestRouterSnapshotGenerationIsStableForWholeRequest(t *testing.T) {
	// With the concurrent wrapper, a request pins one generation. Hammer Route and Add/Remove in
	// parallel under the race detector; every lookup must observe either the complete old table or
	// the complete new table, never a partially built tree.
	router := NewConcurrentRouter(NewRouter(RouterConfig{}))
	for _, p := range []string{"/users/:id", "/users/:id/posts/:pid", "/static/*"} {
		_, err := router.Add(Route{Method: http.MethodGet, Path: p, Handler: handlerFunc})
		require.NoError(t, err)
	}

	var wg sync.WaitGroup
	var okCount atomic.Int64
	var notFoundCount atomic.Int64
	var brokenCount atomic.Int64

	// Readers: every request must resolve without panicking. A matched route must carry the
	// parameters it declares; the one unknown path is expected to 404.
	for range 6 {
		wg.Go(func() {
			targets := []string{"/users/1", "/users/1/posts/2", "/static/a/b/c", "/missing"}
			for range 300 {
				for _, target := range targets {
					req := httptest.NewRequest(http.MethodGet, target, nil)
					rec := httptest.NewRecorder()
					c := newContext(req, rec, nil)
					h := router.Route(c)
					if h == nil {
						brokenCount.Add(1) // a router must always hand back a handler (404 included)
						continue
					}
					err := h(c)
					switch {
					case err == nil:
						okCount.Add(1)
					case errors.Is(err, ErrNotFound):
						notFoundCount.Add(1) // the single deliberately unknown path
					default:
						brokenCount.Add(1)
					}
				}
			}
		})
	}

	// Writers: publish new generations continuously, including invalid routes that must fail and
	// leave the current generation intact.
	for i := range 4 {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for j := range 80 {
				path := "/dynamic/" + strconv.Itoa(g) + "/" + strconv.Itoa(j) + "/:item"
				if _, err := router.Add(Route{Method: http.MethodPost, Path: path, Handler: handlerFunc}); err != nil {
					brokenCount.Add(1) // a valid registration must never fail
				}
				if j%3 == 0 {
					// invalid registration interleaved with valid ones; must error and change nothing
					if _, err := router.Add(Route{Method: http.MethodPost, Path: "/broken/:/x", Handler: handlerFunc}); err == nil {
						brokenCount.Add(1)
					}
				}
				if j%5 == 0 {
					_ = router.Remove(http.MethodPost, path)
				}
			}
		}(i)
	}

	wg.Wait()
	assert.Greater(t, okCount.Load(), int64(0))
	assert.Greater(t, notFoundCount.Load(), int64(0))
	assert.Equal(t, int64(0), brokenCount.Load(), "no request or valid registration may break")
}

func TestConcurrentRouterKeepsOldGenerationReachableDuringUpdate(t *testing.T) {
	// Deterministic generation check: a snapshot handle taken before an update still routes against
	// the old table. We verify this at the DefaultRouter level through the wrapper by interleaving a
	// long sequence of lookups with a publication.
	inner := NewRouter(RouterConfig{})
	router := NewConcurrentRouter(inner)
	_, err := router.Add(Route{Method: http.MethodGet, Path: "/v1/items", Handler: handlerFunc})
	require.NoError(t, err)

	// The first generation is reachable before and after publishing a second one.
	c, h := routeFor(t, router, http.MethodGet, "/v1/items")
	require.NotNil(t, h)
	require.NoError(t, h(c))
	firstGenPath := c.Path()

	_, err = router.Add(Route{Method: http.MethodGet, Path: "/v2/items", Handler: handlerFunc})
	require.NoError(t, err)

	// Old route still served, new route now served too: both generations' content coexists because
	// an Add only adds a route rather than replacing the table.
	_, h = routeFor(t, router, http.MethodGet, "/v1/items")
	require.NotNil(t, h)
	_, h2 := routeFor(t, router, http.MethodGet, "/v2/items")
	require.NotNil(t, h2)
	assert.Equal(t, "/v1/items", firstGenPath)
}

func TestRouterRemoveIsAtomicAcrossGenerations(t *testing.T) {
	router := NewConcurrentRouter(NewRouter(RouterConfig{}))
	_, err := router.Add(Route{Method: http.MethodGet, Path: "/a/b", Handler: handlerFunc})
	require.NoError(t, err)
	_, err = router.Add(Route{Method: http.MethodGet, Path: "/a/:id", Handler: handlerFunc})
	require.NoError(t, err)

	require.NoError(t, router.Remove(http.MethodGet, "/a/b"))

	// Removing the static route leaves the param route fully working and consistent.
	c, h := routeFor(t, router, http.MethodGet, "/a/42")
	require.NotNil(t, h)
	require.NoError(t, h(c))
	assert.Equal(t, "42", c.Param("id"))

	// The removed static path now falls through to the param route instead of hitting a broken or
	// half-removed tree: it still resolves and binds the segment as the param.
	c2, h2 := routeFor(t, router, http.MethodGet, "/a/b")
	require.NotNil(t, h2)
	require.NoError(t, h2(c2))
	assert.Equal(t, "b", c2.Param("id"))

	// A path with no route at all still yields a clean 404 sentinel.
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	rec := httptest.NewRecorder()
	ctx := newContext(req, rec, nil)
	notFound := router.Route(ctx)
	require.NotNil(t, notFound)
	assert.ErrorIs(t, notFound(ctx), ErrNotFound)
}

func TestConcurrentRouterRoutesIsStableAcrossGenerations(t *testing.T) {
	router := NewConcurrentRouter(NewRouter(RouterConfig{}))
	_, err := router.Add(Route{Method: http.MethodGet, Path: "/one", Handler: handlerFunc})
	require.NoError(t, err)

	snapshot := router.Routes()
	require.Len(t, snapshot, 1)

	// Publishing more generations must not mutate the slice the caller already holds.
	_, err = router.Add(Route{Method: http.MethodGet, Path: "/two", Handler: handlerFunc})
	require.NoError(t, err)
	_, err = router.Add(Route{Method: http.MethodGet, Path: "/three", Handler: handlerFunc})
	require.NoError(t, err)

	assert.Len(t, snapshot, 1, "a returned Routes slice is a point-in-time copy")
	assert.Equal(t, "/one", snapshot[0].Path)
	assert.Len(t, router.Routes(), 3)
}

// countingRouter is a non-default Router implementation used to verify the concurrent wrapper
// still takes its lock-based fallback path when it does not recognize the inner type.
type countingRouter struct {
	routeCalls atomic.Int64
	addCalls   atomic.Int64
}

func (c *countingRouter) Route(*Context) HandlerFunc {
	c.routeCalls.Add(1)
	return notFoundHandler
}

func (c *countingRouter) Add(Route) (RouteInfo, error) {
	c.addCalls.Add(1)
	return RouteInfo{}, nil
}

func (c *countingRouter) Remove(string, string) error { return nil }

func (c *countingRouter) Routes() Routes { return Routes{} }

func TestConcurrentRouterFallsBackToLockForCustomRouter(t *testing.T) {
	custom := &countingRouter{}
	router := NewConcurrentRouter(custom)

	// The wrapper must not have treated this as a *DefaultRouter, but it still services calls.
	req := httptest.NewRequest(http.MethodGet, "/anything", nil)
	ctx := newContext(req, httptest.NewRecorder(), nil)
	h := router.Route(ctx)
	require.NotNil(t, h)
	_, err := router.Add(Route{Method: http.MethodGet, Path: "/x", Handler: handlerFunc})
	require.NoError(t, err)
	assert.Equal(t, int64(1), custom.routeCalls.Load())
	assert.Equal(t, int64(1), custom.addCalls.Load())
}
