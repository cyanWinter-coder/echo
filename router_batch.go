// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

// RouteConflictKind categorizes why an atomic route batch was rejected. The kind is stable so
// callers (and tests) can distinguish method, parameter-name, host and middleware conflicts
// without parsing the human-readable message.
type RouteConflictKind string

const (
	// RouteConflictDuplicate means a method+path (and host scope) is already registered or
	// appears twice in the same batch when overwriting is not allowed.
	RouteConflictDuplicate RouteConflictKind = "duplicate"
	// RouteConflictParameter means two patterns occupy the same tree slot for one method but
	// declare different parameter names, which would silently shadow one route.
	RouteConflictParameter RouteConflictKind = "parameter-name"
	// RouteConflictHost means a host scope is malformed or a virtual-host entry collides.
	RouteConflictHost RouteConflictKind = "host"
	// RouteConflictMiddleware means a batch carries an invalid (nil) middleware.
	RouteConflictMiddleware RouteConflictKind = "middleware"
	// RouteConflictInvalid means a route itself is not registrable (empty method, missing handler).
	RouteConflictInvalid RouteConflictKind = "invalid"
	// RouteConflictCancelled means the batch context was canceled before publication.
	RouteConflictCancelled RouteConflictKind = "cancelled"
	// RouteConflictDuplicateOperation means an idempotency key already has an in-flight batch.
	RouteConflictDuplicateOperation RouteConflictKind = "duplicate-operation"
)

// Stable sentinel errors for conflict classification. Use errors.Is/errors.As against the
// returned *AddRouteError; the wrapped *RouteConflictError carries the structured Kind.
var (
	// ErrRouteConflict is the base sentinel for validation conflicts.
	ErrRouteConflict = errors.New("route registration conflict")
	// ErrRouteBatchCancelled wraps context cancellation of a batch registration.
	ErrRouteBatchCancelled = errors.New("route registration batch cancelled")
	// ErrRouteOperationInProgress is returned by an idempotency store when a key is active.
	ErrRouteOperationInProgress = errors.New("route registration operation already in progress")
)

// RouteConflictError describes one rejected registration inside a batch. It is wrapped by the
// usual *AddRouteError so existing error handling (errors.As to *AddRouteError, the
// "METHOD path: ..." message prefix) keeps working.
type RouteConflictError struct {
	// Kind is the stable conflict category.
	Kind RouteConflictKind
	// Index is the position of the offending route in the submitted batch (-1 when not batch-bound).
	Index int
	// Method and Path identify the offending route using the values as submitted.
	Method string
	Path   string
	// Host is the host scope of the offending route, empty for the default table.
	Host string
	// Reason is a stable, human-readable explanation.
	Reason string
	// Err optionally wraps the underlying cause (e.g. context.Canceled).
	Err error
}

func (e *RouteConflictError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "route conflict (%s)", e.Kind)
	if e.Index >= 0 {
		fmt.Fprintf(&b, " at index %d", e.Index)
	}
	if e.Method != "" || e.Path != "" {
		fmt.Fprintf(&b, ": %s %s", e.Method, e.Path)
	}
	if e.Host != "" {
		fmt.Fprintf(&b, " host=%q", e.Host)
	}
	if e.Reason != "" {
		fmt.Fprintf(&b, ": %s", e.Reason)
	}
	return b.String()
}

// Unwrap exposes the underlying cause, defaulting to ErrRouteConflict.
func (e *RouteConflictError) Unwrap() error {
	if e.Err != nil {
		return e.Err
	}
	return ErrRouteConflict
}

// Is lets errors.Is match the category sentinels regardless of the concrete conflict.
func (e *RouteConflictError) Is(target error) bool {
	switch target {
	case ErrRouteConflict:
		return e.Kind != RouteConflictCancelled && e.Kind != RouteConflictDuplicateOperation
	case ErrRouteBatchCancelled:
		return e.Kind == RouteConflictCancelled
	case ErrRouteOperationInProgress:
		return e.Kind == RouteConflictDuplicateOperation
	default:
		return false
	}
}

// BatchRouter is implemented by Routers that can register a whole set of routes atomically:
// all validation runs against one pinned generation and the tree is published in a single
// snapshot switch. *DefaultRouter and the concurrency wrapper implement it. Custom Router
// implementations keep working through the Router interface alone.
type BatchRouter interface {
	Router
	// AddRoutes validates and registers routes as one atomic batch. On error the router state
	// is unchanged and the returned error wraps *AddRouteError (which wraps *RouteConflictError
	// for validation conflicts).
	AddRoutes(routes []Route) (Routes, error)
}

var (
	_ Router      = (*DefaultRouter)(nil)
	_ Router      = (*concurrentRouter)(nil)
	_ BatchRouter = (*DefaultRouter)(nil)
	_ BatchRouter = (*concurrentRouter)(nil)
)

// RouteBatch is an atomic set of route registrations with an optional idempotency Key.
// When Key is non-empty, RegisterRouteBatch deduplicates concurrent and repeated operations:
// a completed key replays its stored Routes, while a key with an in-flight batch yields a
// stable duplicate-operation conflict. A failed or canceled batch releases the key so the
// operation can be retried.
type RouteBatch struct {
	Routes []Route
	Key    string
}

// RouteBatchResult is the outcome of a RegisterRouteBatch call.
type RouteBatchResult struct {
	// Routes are the RouteInfo values of the registered (or replayed) batch.
	Routes Routes
	// Key is the idempotency key used, empty when the batch had no key.
	Key string
	// Replayed is true when the result is the stored outcome of an earlier completed batch.
	Replayed bool
}

// routeSlotKey identifies the exact tree node + method slot a route's terminal handler lands
// on. Parameter names are replaced by the ':' marker in treePath, so two patterns that differ
// only in parameter names share a structural slot and would shadow each other for the same
// method. The declared parameter-name signature is carried separately for the conflict compare.
type routeSlotKey struct {
	host     string
	method   string
	treePath string
	markers  string
}

func exactRouteKey(host, method, normalizedPath string) string {
	return host + "\x00" + method + "\x00" + normalizedPath
}

// makeRouteSlot returns the structural slot key and the route's parameter-name signature
// (names in declaration order, "*" for a trailing wildcard).
func makeRouteSlot(host, method, normalizedPath string) (routeSlotKey, string) {
	parts := parseRoutePath(normalizedPath)
	treePath, paramMarkers := routeTreePath(parts)
	names := make([]string, 0, len(parts))
	for _, part := range parts {
		switch part.kind {
		case paramKind:
			names = append(names, part.value)
		case anyKind:
			names = append(names, "*")
			break // routeTreePath truncates the pattern at the wildcard, as Add does
		}
	}
	markerText := make([]string, len(paramMarkers))
	for i, m := range paramMarkers {
		markerText[i] = strconv.Itoa(m)
	}
	key := routeSlotKey{
		host:     host,
		method:   method,
		treePath: treePath,
		markers:  strings.Join(markerText, ","),
	}
	return key, strings.Join(names, "\x00")
}

// routeBatchIndex is the conflict view of one pinned generation across all host tables.
type routeBatchIndex struct {
	exact map[string]struct{}
	slots map[routeSlotKey]string // structural slot -> declared parameter-name signature
}

func newRouteBatchIndex(snap *routerSnapshot) *routeBatchIndex {
	idx := &routeBatchIndex{
		exact: make(map[string]struct{}),
		slots: make(map[routeSlotKey]string),
	}
	addTable := func(host string, table *routerSnapshot) {
		for _, rr := range table.routes {
			normalized := normalizePathSlash(rr.Path)
			idx.exact[exactRouteKey(host, rr.Method, normalized)] = struct{}{}
			slot, names := makeRouteSlot(host, rr.Method, normalized)
			if _, exists := idx.slots[slot]; !exists {
				idx.slots[slot] = names
			}
		}
	}
	addTable("", snap)
	for host, table := range snap.hosts {
		addTable(host, table)
	}
	return idx
}

func batchConflictError(rt Route, index int, kind RouteConflictKind, reason string, inner error) error {
	ce := &RouteConflictError{
		Kind:   kind,
		Index:  index,
		Method: rt.Method,
		Path:   rt.Path,
		Host:   rt.Host,
		Reason: reason,
		Err:    inner,
	}
	return newAddRouteError(rt, ce)
}

func batchCancelledError(routes []Route, index int, cause error) error {
	rt := Route{}
	if index >= 0 && index < len(routes) {
		rt = routes[index]
	} else if len(routes) > 0 {
		rt = routes[0]
	}
	ce := &RouteConflictError{
		Kind:   RouteConflictCancelled,
		Index:  index,
		Method: rt.Method,
		Path:   rt.Path,
		Host:   rt.Host,
		Reason: "route registration batch cancelled: " + cause.Error(),
		Err:    cause,
	}
	return newAddRouteError(rt, ce)
}

func ctxDone(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}

// preparedBatchRoute is one validated route ready to insert into a private generation.
type preparedBatchRoute struct {
	route     Route
	path      string
	parts     []routePathPart
	treePath  string
	markers   []int
	ri        RouteInfo
	rm        routeMethod
	partial   routeMethod
	slot      routeSlotKey
	slotNames string
}

// prepareBatch runs every validation against the pinned snapshot and builds the insertion
// artifacts. It mutates only local copies of the submitted Routes (nil-handler defaults); the
// published router is not touched until the caller clones and commits.
func (r *DefaultRouter) prepareBatch(ctx context.Context, snap *routerSnapshot, routes []Route) ([]preparedBatchRoute, error) {
	index := newRouteBatchIndex(snap)
	seenExact := make(map[string]int, len(routes))
	seenSlot := make(map[routeSlotKey]int, len(routes))
	prepared := make([]preparedBatchRoute, 0, len(routes))

	for i := range routes {
		if err := ctxDone(ctx); err != nil {
			return nil, batchCancelledError(routes, i, err)
		}

		rt := routes[i]

		// Apply the same nil-handler defaults and error category as single Add.
		if rt.Handler == nil {
			switch rt.Method {
			case RouteNotFound:
				rt.Handler = r.notFoundHandler
			case http.MethodOptions:
				rt.Handler = r.optionsMethodHandler
			default:
				return nil, newAddRouteError(rt, errors.New("adding route without handler function"))
			}
		}
		if strings.TrimSpace(rt.Method) == "" {
			return nil, batchConflictError(rt, i, RouteConflictInvalid, "route method must not be empty", ErrRouteConflict)
		}

		path := normalizePathSlash(rt.Path)
		if err := validateRoutePath(path); err != nil {
			return nil, newAddRouteError(rt, err)
		}

		for _, mw := range rt.Middlewares {
			if mw == nil {
				return nil, batchConflictError(rt, i, RouteConflictMiddleware,
					"middleware list contains a nil MiddlewareFunc", ErrRouteConflict)
			}
		}

		if rt.Host != "" && strings.ContainsAny(rt.Host, "/ \t\r\n") {
			return nil, batchConflictError(rt, i, RouteConflictHost,
				fmt.Sprintf("invalid host scope %q (must be a host optionally with :port)", rt.Host), ErrRouteConflict)
		}

		allowOverwrite := r.allowOverwritingRoute || rt.allowOverwrite
		slot, slotNames := makeRouteSlot(rt.Host, rt.Method, path)
		exKey := exactRouteKey(rt.Host, rt.Method, path)

		// Conflicts inside the submitted batch itself.
		if j, ok := seenExact[exKey]; ok && !allowOverwrite {
			return nil, batchConflictError(rt, i, RouteConflictDuplicate,
				fmt.Sprintf("adding duplicate route (same method+path) is not allowed (duplicate of batch index %d)", j),
				errors.New("adding duplicate route (same method+path) is not allowed"))
		}
		seenExact[exKey] = i

		if j, ok := seenSlot[slot]; ok {
			if prepared[j].slotNames != slotNames {
				return nil, batchConflictError(rt, i, RouteConflictParameter,
					fmt.Sprintf("parameter names conflict with batch index %d: %q and %q map to the same path slot",
						j, prepared[j].slotNames, slotNames),
					ErrRouteConflict)
			}
		} else {
			seenSlot[slot] = i
		}

		// Conflicts with the currently published generation.
		if !allowOverwrite {
			if _, ok := index.exact[exKey]; ok {
				return nil, batchConflictError(rt, i, RouteConflictDuplicate,
					"adding duplicate route (same method+path) is not allowed",
					errors.New("adding duplicate route (same method+path) is not allowed"))
			}
		}
		if existingNames, ok := index.slots[slot]; ok && existingNames != slotNames {
			return nil, batchConflictError(rt, i, RouteConflictParameter,
				fmt.Sprintf("parameter name conflict with an existing route at the same path slot: existing parameters %q vs batch parameters %q",
					existingNames, slotNames),
				ErrRouteConflict)
		}

		// Build the compiled handler chain and tree artifacts exactly like Add.
		h := applyMiddleware(rt.Handler, rt.Middlewares...)
		var headH HandlerFunc
		if r.autoHandleHEAD && rt.Method == http.MethodGet {
			headH = wrapHeadHandler(h)
		}

		parts := parseRoutePath(path)
		paramNames := make([]string, 0, len(parts))
		for _, part := range parts {
			if part.kind == paramKind {
				paramNames = append(paramNames, part.value)
			} else if part.kind == anyKind {
				paramNames = append(paramNames, "*")
				break
			}
		}
		ri := rt.ToRouteInfo(paramNames)
		rm := routeMethod{
			RouteInfo:          &RouteInfo{Method: rt.Method, Path: path, Host: rt.Host, Parameters: append([]string(nil), paramNames...), Name: rt.Name},
			handler:            h,
			orgRouteInfo:       ri,
			wrappedHeadHandler: headH,
		}
		partial := routeMethod{RouteInfo: &RouteInfo{Method: rt.Method, Host: rt.Host}}
		treePath, paramMarkers := routeTreePath(parts)

		prepared = append(prepared, preparedBatchRoute{
			route:     rt,
			path:      path,
			parts:     parts,
			treePath:  treePath,
			markers:   paramMarkers,
			ri:        ri,
			rm:        rm,
			partial:   partial,
			slot:      slot,
			slotNames: slotNames,
		})
	}
	return prepared, nil
}

// addRoutesLocked validates and publishes one batch. The caller must hold r.writeMu (or be
// the single writer through the concurrency wrapper).
func (r *DefaultRouter) addRoutesLocked(ctx context.Context, routes []Route) (Routes, error) {
	if len(routes) == 0 {
		return Routes{}, nil
	}
	snap := r.loadSnapshot()
	prepared, err := r.prepareBatch(ctx, snap, routes)
	if err != nil {
		return nil, err // nothing was cloned or published
	}

	// Build the complete next generation on a private clone. Every route is inserted before
	// the single atomic pointer swap, so observers never see a partially published batch.
	next := snap.clone()
	ris := make(Routes, 0, len(prepared))
	for _, p := range prepared {
		tbl := next.hostTable(p.route.Host, true)
		if err := tbl.add(p.parts, p.treePath, p.markers, p.route.Method, p.rm, p.partial); err != nil {
			return nil, newAddRouteError(p.route, err) // discard next; published generation untouched
		}
		tbl.storeRouteInfo(p.ri)
		ris = append(ris, p.ri)
	}
	r.commit(next)
	return ris, nil
}

// AddRoutes atomically registers all routes in one snapshot switch. The whole batch is
// validated (syntax, duplicates, parameter-name slots, host scopes and middleware) against the
// current generation and within the batch first. On any failure the router keeps serving the
// previous generation and the returned error is a stable *AddRouteError wrapping a
// *RouteConflictError.
func (r *DefaultRouter) AddRoutes(routes []Route) (Routes, error) {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	return r.addRoutesLocked(context.Background(), routes)
}

// AddRouteBatch is the variadic convenience form of AddRoutes.
func (r *DefaultRouter) AddRouteBatch(routes ...Route) (Routes, error) {
	return r.AddRoutes(routes)
}

// RegisterRoutes is the context-aware form of AddRoutes. Cancellation is checked before
// validation and between routes; a canceled batch publishes nothing and returns an error
// wrapping context.Canceled/DeadlineExceeded.
func (r *DefaultRouter) RegisterRoutes(ctx context.Context, routes []Route) (Routes, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, batchCancelledError(routes, -1, err)
	}
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, batchCancelledError(routes, -1, err)
	}
	return r.addRoutesLocked(ctx, routes)
}

// addRoutesSequentially is the best-effort fallback for Router implementations that do not
// implement BatchRouter. It preserves the Router.Add contract but cannot offer cross-route
// atomicity; the DefaultRouter and NewConcurrentRouter always take the atomic path.
func addRoutesSequentially(router Router, routes []Route) (Routes, error) {
	ris := make(Routes, 0, len(routes))
	for _, rt := range routes {
		ri, err := router.Add(rt)
		if err != nil {
			return ris, err
		}
		ris = append(ris, ri)
	}
	return ris, nil
}

// AddRoutes implements BatchRouter for the concurrency wrapper. The wrapper write lock
// serializes whole batches against other Add/Remove calls; when the inner router is itself a
// BatchRouter (the DefaultRouter case) the atomic batch path is used.
func (r *concurrentRouter) AddRoutes(routes []Route) (Routes, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if br, ok := r.router.(BatchRouter); ok {
		return br.AddRoutes(routes)
	}
	return addRoutesSequentially(r.router, routes)
}

// AddRouteBatch is the variadic convenience form of concurrentRouter.AddRoutes.
func (r *concurrentRouter) AddRouteBatch(routes ...Route) (Routes, error) {
	return r.AddRoutes(routes)
}

// RegisterRoutes is the context-aware batch entry point for the concurrency wrapper.
func (r *concurrentRouter) RegisterRoutes(ctx context.Context, routes []Route) (Routes, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, batchCancelledError(routes, -1, err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, batchCancelledError(routes, -1, err)
	}
	if rr, ok := r.router.(interface {
		RegisterRoutes(context.Context, []Route) (Routes, error)
	}); ok {
		return rr.RegisterRoutes(ctx, routes)
	}
	return addRoutesSequentially(r.router, routes)
}

// AddRoutes registers a group of routes on the Echo instance atomically. The Echo OnAddRoute
// hook runs for every route before publication (with the same prefixed Route the single-route
// path would pass). On failure no route reaches the router and subsequent requests keep being
// served by the previous snapshot.
func (e *Echo) AddRoutes(routes []Route) (Routes, error) {
	return e.registerRoutes(context.Background(), routes)
}

// AddRouteBatch is the variadic convenience form of Echo.AddRoutes.
func (e *Echo) AddRouteBatch(routes ...Route) (Routes, error) {
	return e.AddRoutes(routes)
}

// RegisterRoutes is the context-aware form of Echo.AddRoutes.
func (e *Echo) RegisterRoutes(ctx context.Context, routes []Route) (Routes, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	return e.registerRoutes(ctx, routes)
}

func (e *Echo) registerRoutes(ctx context.Context, routes []Route) (Routes, error) {
	for i := range routes {
		if e.OnAddRoute != nil {
			if err := e.OnAddRoute(routes[i]); err != nil {
				return nil, err
			}
		}
	}

	var (
		ris Routes
		err error
	)
	if rr, ok := e.router.(interface {
		RegisterRoutes(context.Context, []Route) (Routes, error)
	}); ok {
		ris, err = rr.RegisterRoutes(ctx, routes)
	} else if br, ok := e.router.(BatchRouter); ok {
		ris, err = br.AddRoutes(routes)
	} else {
		ris, err = addRoutesSequentially(e.router, routes)
	}
	if err != nil {
		return nil, err
	}

	if len(ris) > 0 {
		maxParams := int32(0) // #nosec G115 -- parameter counts are small
		for _, ri := range ris {
			if n := int32(len(ri.Parameters)); n > maxParams { // #nosec G115
				maxParams = n
			}
		}
		if maxParams > e.contextPathParamAllocSize.Load() {
			e.contextPathParamAllocSize.Store(maxParams)
		}
	}
	return ris, nil
}

// AddRoutes registers all routes in the group with the group prefix and group middleware
// applied to every entry, as one atomic batch. The combination mirrors Group.AddRoute
// (prefix concatenation without an inserted slash; group middleware runs before route
// middleware) but publishes the whole set only after every entry validates.
func (g *Group) AddRoutes(routes []Route) (Routes, error) {
	prefixed := make([]Route, len(routes))
	for i, rt := range routes {
		prefixed[i] = rt.WithPrefix(g.prefix, append([]MiddlewareFunc{}, g.middleware...))
	}
	return g.echo.AddRoutes(prefixed)
}

// AddRouteBatch is the variadic convenience form of Group.AddRoutes.
func (g *Group) AddRouteBatch(routes ...Route) (Routes, error) {
	return g.AddRoutes(routes)
}

// RegisterRoutes is the context-aware form of Group.AddRoutes.
func (g *Group) RegisterRoutes(ctx context.Context, routes []Route) (Routes, error) {
	prefixed := make([]Route, len(routes))
	for i, rt := range routes {
		prefixed[i] = rt.WithPrefix(g.prefix, append([]MiddlewareFunc{}, g.middleware...))
	}
	return g.echo.RegisterRoutes(ctx, prefixed)
}

// RegisterRouteBatch registers an atomic batch on the group (prefix/middleware applied) with
// optional idempotency Key, delegating key coordination to the Echo instance.
func (g *Group) RegisterRouteBatch(ctx context.Context, batch RouteBatch) (RouteBatchResult, error) {
	prefixed := make([]Route, len(batch.Routes))
	for i, rt := range batch.Routes {
		prefixed[i] = rt.WithPrefix(g.prefix, append([]MiddlewareFunc{}, g.middleware...))
	}
	return g.echo.RegisterRouteBatch(ctx, RouteBatch{Routes: prefixed, Key: batch.Key})
}

// RegisterRouteBatch registers batch atomically on the Echo instance. When batch.Key is empty
// this is equivalent to RegisterRoutes. When the key is set, the in-process RouteBatchStore
// coordinates duplicate and concurrent operations: exactly one batch for a key completes;
// later calls replay the stored result, concurrent callers receive a stable
// RouteConflictDuplicateOperation conflict, and a failed or canceled batch releases the key.
func (e *Echo) RegisterRouteBatch(ctx context.Context, batch RouteBatch) (RouteBatchResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if batch.Key == "" {
		ris, err := e.RegisterRoutes(ctx, batch.Routes)
		return RouteBatchResult{Routes: ris}, err
	}

	store := e.batchStore()
	if rec, ok := store.Lookup(batch.Key); ok {
		return RouteBatchResult{Routes: rec.Routes.Clone(), Key: batch.Key, Replayed: true}, nil
	}

	lease, err := store.Begin(batch.Key)
	if err != nil {
		return RouteBatchResult{Key: batch.Key}, batchConflictError(Route{Method: "batch", Path: batch.Key}, -1,
			RouteConflictDuplicateOperation, "another registration batch with the same key is in progress", err)
	}
	if lease == nil {
		// A concurrent winner completed between our Lookup and Begin; replay its record.
		if rec, ok := store.Lookup(batch.Key); ok {
			return RouteBatchResult{Routes: rec.Routes.Clone(), Key: batch.Key, Replayed: true}, nil
		}
		return RouteBatchResult{Key: batch.Key}, batchConflictError(Route{Method: "batch", Path: batch.Key}, -1,
			RouteConflictDuplicateOperation, "idempotency key state changed concurrently", ErrRouteOperationInProgress)
	}

	ris, err := e.RegisterRoutes(ctx, batch.Routes)
	if err != nil {
		lease.Cancel() // do not occupy the key after failure/cancellation: retry must be possible
		return RouteBatchResult{Key: batch.Key}, err
	}
	lease.Confirm(ris.Clone())
	return RouteBatchResult{Routes: ris, Key: batch.Key}, nil
}

func (e *Echo) batchStore() RouteBatchStore {
	if e.routeBatchStore == nil {
		// Lazy default for Echo values constructed without New (tests and zero-value use).
		e.routeBatchStore = NewMemoryRouteBatchStore()
	}
	return e.routeBatchStore
}
