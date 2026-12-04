// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// NewVirtualHostHandler creates instance of Echo that routes requests to given virtual hosts
// when hosts in request does not exist in given map the request is served by returned Echo instance.
func NewVirtualHostHandler(vhosts map[string]*Echo) *Echo {
	e := New()
	e.serveHTTPFunc = func(w http.ResponseWriter, r *http.Request) {
		if vh, ok := vhosts[r.Host]; ok {
			vh.ServeHTTP(w, r)
			return
		}
		e.serveHTTP(w, r) // unknown host in request
	}
	return e
}

// VirtualHostEntry is one host -> Echo routing table pair for an atomic virtual-host batch.
type VirtualHostEntry struct {
	// Host is the exact Host header value (optionally including :port).
	Host string
	// Echo is the routing table that serves requests for Host.
	Echo *Echo
}

// virtualHostGeneration is one immutable snapshot of the host table map. A generation is never
// mutated after publication; batch registration builds a copy and atomically swaps the pointer,
// so concurrent requests always dispatch against one complete host table.
type virtualHostGeneration struct {
	hosts map[string]*Echo
}

// VirtualHostRegistry is a concurrency-safe registry of virtual hosts with atomic batch
// publication. Unlike NewVirtualHostHandler with a caller-owned map, registrations validate
// every host entry first (empty host, nil Echo, intra-batch and existing collisions) and only
// then switch the whole host snapshot. Concurrent Register/RegisterBatch calls are serialized
// and exactly one complete batch wins; a conflicting batch returns a stable *RouteConflictError
// and leaves the published host table untouched.
//
// Reads (dispatch) never take the write lock and pin one generation per request, so hot host
// registration does not block in-flight requests.
type VirtualHostRegistry struct {
	current    atomic.Pointer[virtualHostGeneration]
	publishMu  sync.Mutex
	dispatcher *Echo
}

// NewVirtualHostRegistry creates an empty registry. The returned registry's Handler Echo is the
// dispatch entry point: requests whose Host matches a registered host are forwarded to that
// host's Echo; all other requests are served by the dispatcher Echo itself (register default
// routes on Handler() to customize the default-host behavior, exactly like the Echo returned by
// NewVirtualHostHandler).
func NewVirtualHostRegistry() *VirtualHostRegistry {
	r := &VirtualHostRegistry{}
	r.current.Store(&virtualHostGeneration{hosts: make(map[string]*Echo)})

	r.dispatcher = New()
	r.dispatcher.serveHTTPFunc = func(w http.ResponseWriter, req *http.Request) {
		if vh, ok := r.Lookup(req.Host); ok && vh != nil {
			vh.ServeHTTP(w, req)
			return
		}
		r.dispatcher.serveHTTP(w, req) // unknown host in request: default table
	}
	return r
}

// Handler returns the Echo that dispatches requests through the registry. It implements
// http.Handler and can be passed to http.Server or used with httptest.
func (r *VirtualHostRegistry) Handler() *Echo {
	return r.dispatcher
}

// ServeHTTP implements http.Handler by delegating to the dispatcher Echo.
func (r *VirtualHostRegistry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.dispatcher.ServeHTTP(w, req)
}

// Lookup returns the Echo registered for host and whether a host scope exists. The returned
// value comes from the pinned generation; the map must not be mutated by callers.
func (r *VirtualHostRegistry) Lookup(host string) (*Echo, bool) {
	gen := r.current.Load()
	vh, ok := gen.hosts[host]
	return vh, ok
}

// Register adds or (with overwrite=true) replaces one virtual host. It is a convenience wrapper
// around RegisterBatch.
func (r *VirtualHostRegistry) Register(host string, vh *Echo, overwrite bool) error {
	return r.RegisterBatch([]VirtualHostEntry{{Host: host, Echo: vh}}, overwrite)
}

// RegisterBatch validates all entries against the current generation and within the batch, then
// publishes a new host snapshot in one atomic switch. On any conflict the previous generation
// stays fully in service and the returned error is a *RouteConflictError with Kind
// RouteConflictHost (or RouteConflictInvalid for malformed entries).
func (r *VirtualHostRegistry) RegisterBatch(entries []VirtualHostEntry, overwrite bool) error {
	r.publishMu.Lock()
	defer r.publishMu.Unlock()

	current := r.current.Load()
	next := &virtualHostGeneration{hosts: make(map[string]*Echo, len(current.hosts)+len(entries))}
	for host, vh := range current.hosts {
		next.hosts[host] = vh
	}

	seen := make(map[string]int, len(entries))
	for i, entry := range entries {
		host := strings.TrimSpace(entry.Host)
		if host == "" {
			return &RouteConflictError{
				Kind:   RouteConflictInvalid,
				Index:  i,
				Reason: "virtual host entry has an empty host",
				Err:    ErrRouteConflict,
			}
		}
		if entry.Echo == nil {
			return &RouteConflictError{
				Kind:   RouteConflictInvalid,
				Index:  i,
				Host:   host,
				Reason: "virtual host entry has a nil Echo router",
				Err:    ErrRouteConflict,
			}
		}
		if j, dup := seen[host]; dup {
			return &RouteConflictError{
				Kind:   RouteConflictHost,
				Index:  i,
				Host:   host,
				Reason: "duplicate host in the same registration batch (index " + strconv.Itoa(j) + ")",
				Err:    ErrRouteConflict,
			}
		}
		seen[host] = i
		if _, exists := current.hosts[host]; exists && !overwrite {
			return &RouteConflictError{
				Kind:   RouteConflictHost,
				Index:  i,
				Host:   host,
				Reason: "host already registered; pass overwrite to replace it",
				Err:    ErrRouteConflict,
			}
		}
		next.hosts[host] = entry.Echo
	}

	r.current.Store(next)
	return nil
}

// Hosts returns a snapshot copy of the currently registered host names, sorted for stable output.
func (r *VirtualHostRegistry) Hosts() []string {
	gen := r.current.Load()
	hosts := make([]string, 0, len(gen.hosts))
	for host := range gen.hosts {
		hosts = append(hosts, host)
	}
	slices.Sort(hosts)
	return hosts
}
