package echo

import (
	"sync"
)

// NewConcurrentRouter creates concurrency safe Router which routes can be added/removed safely
// even after http.Server has been started.
//
// When it wraps a *DefaultRouter, requests pin one immutable generation of the routing table for
// their whole lookup through an atomic pointer: they run entirely against either the old table or
// the complete new one, never a half-updated tree, and readers do not block (and are not blocked
// by) route registration. A Router implementation supplied by the caller is instead protected with
// a read/write lock, as its internal synchronization is unknown.
func NewConcurrentRouter(r Router) Router {
	cr := &concurrentRouter{
		mu:     sync.RWMutex{},
		router: r,
	}
	if dr, ok := r.(*DefaultRouter); ok {
		cr.defaultRouter = dr
	}
	return cr
}

type concurrentRouter struct {
	// mu serializes writes and guards Route/Routes calls against a custom, non-default Router.
	// Reads of a *DefaultRouter do not take it, because its generations are published atomically
	// and are immutable.
	mu            sync.RWMutex
	router        Router
	defaultRouter *DefaultRouter
}

func (r *concurrentRouter) Route(c *Context) HandlerFunc {
	if r.defaultRouter != nil {
		// The atomic snapshot load inside DefaultRouter.Route pins one generation, so this is safe
		// to run concurrently with Add/Remove without holding the write lock.
		return r.defaultRouter.Route(c)
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	return r.router.Route(c)
}

func (r *concurrentRouter) Routes() Routes {
	if r.defaultRouter != nil {
		// The generation's route slice is immutable; clone it so callers can keep the result while
		// later registrations publish another generation.
		return r.defaultRouter.Routes().Clone()
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	return r.router.Routes().Clone()
}

func (r *concurrentRouter) Add(routable Route) (RouteInfo, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.router.Add(routable)
}

func (r *concurrentRouter) Remove(method string, path string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.router.Remove(method, path)
}
