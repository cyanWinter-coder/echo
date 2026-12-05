// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"context"
	"crypto/tls"
	"errors"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"time"
)

// defaultGracefulTimeout is used when [LifecycleConfig.GracefulTimeout] is zero.
// It mirrors the historical [StartConfig] graceful shutdown default.
const defaultGracefulTimeout = 10 * time.Second

// LifecyclePhase is the phase of a [Lifecycle] server.
//
// The lifecycle is defined as four ordered phases:
//
//   - [PhaseStarting] (启动): every configured listener is created and bound.
//     Nothing is reported as ready yet and no connection is accepted.
//   - [PhaseRunning] (运行): all listeners opened successfully, ready has been
//     reported and the server accepts connections.
//   - [PhaseDraining] (排空): shutdown was requested. All listeners are closed
//     immediately so no new connection is accepted; only connections that were
//     already accepted are waited for.
//   - [PhaseStopped] (停止): the drain finished, either because every accepted
//     request completed naturally or because the forced deadline was reached.
//
// [PhaseFailed] is the terminal boot-failure state: opening the listener set
// failed and every resource opened by that attempt was rolled back.
type LifecyclePhase int32

const (
	// PhaseStarting is the boot phase while listeners are opened.
	PhaseStarting LifecyclePhase = iota
	// PhaseRunning is the serving phase after all listeners are ready.
	PhaseRunning
	// PhaseDraining is the graceful drain phase after shutdown starts.
	PhaseDraining
	// PhaseStopped is the terminal phase after the drain completed.
	PhaseStopped
	// PhaseFailed is the terminal phase after a startup failure and rollback.
	PhaseFailed
)

// String returns the stable, human readable name of the phase.
func (p LifecyclePhase) String() string {
	switch p {
	case PhaseStarting:
		return "starting"
	case PhaseRunning:
		return "running"
	case PhaseDraining:
		return "draining"
	case PhaseStopped:
		return "stopped"
	case PhaseFailed:
		return "failed"
	default:
		return "unknown"
	}
}

// DrainOutcome is the deterministic result of a shutdown drain.
//
// It separates a natural completion (all accepted requests finished before the
// deadline) from a forced cutoff (the drain context expired while requests were
// still in flight) so callers never have to infer the result from a log line or
// from a possibly duplicate callback.
type DrainOutcome struct {
	// Completed is true when [http.Server.Shutdown] returned nil, i.e. the
	// server reached quiescence and every accepted request finished naturally.
	Completed bool

	// TimedOut is true when the drain deadline/context expired before
	// quiescence. In that case Err wraps [context.DeadlineExceeded].
	TimedOut bool

	// Canceled is true when the drain context was canceled by the caller.
	Canceled bool

	// ForceClosed is true when [Lifecycle.Close] terminated the server
	// immediately instead of running a graceful drain.
	ForceClosed bool

	// Err is the error returned by [http.Server.Shutdown] (or
	// [http.Server.Close] for a force close). It is nil on a clean drain.
	Err error

	// Duration is the time spent inside the drain/close operation.
	Duration time.Duration
}

// ListenerConfig describes one listener managed by a [Lifecycle].
//
// A single [Lifecycle] may manage several listeners at once (for example one
// plain HTTP listener and one HTTPS listener). The lifecycle opens every
// listener during [PhaseStarting] and reports ready only after all of them are
// up; a failure while opening any listener rolls back the whole attempt.
type ListenerConfig struct {
	// Network is the network passed to [net.ListenConfig.Listen].
	// Defaults to "tcp" when Address is used.
	Network string

	// Address is the listen address, e.g. "127.0.0.1:0" for an ephemeral
	// port. Ignored when Listener is set.
	Address string

	// Listener is an already created listener. When set it is used as-is and
	// the Network/Address/TLS/Cert* fields are ignored. The lifecycle takes
	// ownership of it and closes it on rollback/shutdown.
	Listener net.Listener

	// TLS wraps the opened listener with [tls.NewListener] using TLSConfig.
	TLS bool

	// TLSConfig is the TLS configuration used when TLS is true. When nil and
	// no certificate material is supplied the default Echo TLS configuration
	// (minimum TLS 1.2 with h2 ALPN) is used.
	TLSConfig *tls.Config

	// CertFile and KeyFile are optional certificate/key material in the same
	// forms accepted by [StartConfig.StartTLS]: a string is treated as a file
	// path resolved through CertFilesystem, a []byte is treated as PEM content.
	// When set, a keypair is loaded during the starting phase and attached to
	// TLSConfig (overwriting its Certificates field).
	CertFile any
	KeyFile  any

	// CertFilesystem is the filesystem used to read string CertFile/KeyFile
	// paths. Defaults to the current directory via [os.DirFS].
	CertFilesystem fs.FS

	// AddrFunc is called once after this listener is bound (and TLS-wrapped),
	// before the aggregate ready is reported. It is useful for tests with
	// ":0" addresses to learn the actual bound address.
	AddrFunc func(addr net.Addr)
}

// LifecycleConfig configures a [Lifecycle] server manager.
type LifecycleConfig struct {
	// Handler is the HTTP handler served by every listener (usually an *Echo).
	Handler http.Handler

	// Listeners is the full set of listeners opened as one atomic startup
	// attempt. The order is the opening order; addresses reported by
	// [ListenerConfig.AddrFunc] follow the same order.
	Listeners []ListenerConfig

	// GracefulTimeout is the maximum time the context-triggered automatic
	// drain waits for accepted requests. A zero value defaults to 10 seconds.
	// A negative value disables the automatic drain triggered by the Start
	// context (the server then only stops via [Lifecycle.Shutdown] or
	// [Lifecycle.Close]), matching the historical [StartConfig] behavior.
	GracefulTimeout time.Duration

	// OnShutdownError is called exactly once with the error returned by the
	// underlying graceful shutdown (for example [context.DeadlineExceeded]
	// when the forced deadline was reached). When nil, the error is logged.
	OnShutdownError func(err error)

	// BeforeServeFunc is called with the shared [http.Server] after all
	// listeners are open and before serving starts. Returning an error fails
	// startup and rolls back every opened listener.
	BeforeServeFunc func(s *http.Server) error

	// OnRunning is called once after every listener is ready and the phase has
	// transitioned to [PhaseRunning], just before accept loops start. It is
	// intended for banners/logging and must not block.
	OnRunning func(l *Lifecycle)

	// Logger is used for the http.Server error log and for shutdown errors
	// when OnShutdownError is nil. When nil a JSON logger writing to stdout
	// is used (or the Echo instance logger when Handler is an *Echo).
	Logger *slog.Logger
}

// Lifecycle is the four-phase manager for one or more HTTP(S) listeners sharing
// a single [http.Server] and handler.
//
// A Lifecycle is safe for concurrent use. Its shutdown is idempotent: repeated
// calls to [Lifecycle.Shutdown] (including duplicate cancellation signals) run
// the drain exactly once and every caller observes the same [DrainOutcome].
//
// The zero value is not usable; create one with [NewLifecycle].
type Lifecycle struct {
	cfg    LifecycleConfig
	logger *slog.Logger
	server *http.Server

	mu        sync.Mutex
	phase     LifecyclePhase
	readyCh   chan struct{}
	stopDone  chan struct{} // closed once the single stop sequence has published its result
	result    DrainOutcome
	closeErr  error
	listeners []net.Listener

	startOnce sync.Once
	startErr  error
	started   bool

	serveWg   sync.WaitGroup
	serveErrs []error

	autoWg     sync.WaitGroup
	lifeCtx    context.Context
	lifeCancel context.CancelFunc

	closeOnce sync.Once
}

// NewLifecycle creates a lifecycle manager for the given configuration without
// opening any listener yet. Call [Lifecycle.Start] to enter the starting phase.
func NewLifecycle(cfg LifecycleConfig) *Lifecycle {
	logger := cfg.Logger
	if logger == nil {
		logger = serverLogger(cfg.Handler)
	}
	l := &Lifecycle{
		cfg:     cfg,
		logger:  logger,
		phase:   PhaseStarting,
		readyCh: make(chan struct{}),
	}
	l.server = newHTTPServer(cfg.Handler, logger)
	l.lifeCtx, l.lifeCancel = context.WithCancel(context.Background())
	return l
}

// Phase returns the current lifecycle phase.
func (l *Lifecycle) Phase() LifecyclePhase {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.phase
}

// Ready returns a channel that is closed exactly once when every configured
// listener has opened successfully and the lifecycle entered [PhaseRunning].
// If [Lifecycle.Start] fails the channel is never closed; the error returned by
// Start (and [Lifecycle.Err]) describes the rolled-back failure.
func (l *Lifecycle) Ready() <-chan struct{} {
	return l.readyCh
}

// Err returns the startup error, if Start failed. It does not include errors
// from the serving phase; use [Lifecycle.Wait] for those.
func (l *Lifecycle) Err() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.startErr
}

// Server returns the shared underlying [http.Server]. It is intended for
// advanced integrations; most configuration should go through
// [LifecycleConfig.BeforeServeFunc].
func (l *Lifecycle) Server() *http.Server {
	return l.server
}

// Addresses returns the addresses of all managed listeners in configuration
// order after a successful Start. The returned slice is a copy.
func (l *Lifecycle) Addresses() []net.Addr {
	l.mu.Lock()
	listeners := append([]net.Listener(nil), l.listeners...)
	l.mu.Unlock()
	addrs := make([]net.Addr, 0, len(listeners))
	for _, ln := range listeners {
		addrs = append(addrs, ln.Addr())
	}
	return addrs
}

// Start enters [PhaseStarting], opens all configured listeners in order and
// only then reports ready and launches the accept loops.
//
// If any listener cannot be opened, or [LifecycleConfig.BeforeServeFunc]
// fails, every listener opened by this attempt is closed (rollback), the
// phase becomes [PhaseFailed] and the causal error is returned unchanged.
// A later Start call on the same Lifecycle returns the cached startup result
// without touching any resource; create a new Lifecycle (or reuse the Echo
// handler with a new Lifecycle) to serve again after a failure.
//
// Cancellation of ctx triggers the automatic graceful drain configured by
// GracefulTimeout (unless it is negative). The method returns once the server
// is running; use [Lifecycle.Run] for the blocking Start-and-wait flow or
// [Lifecycle.Shutdown]/[Lifecycle.Close] to stop it.
func (l *Lifecycle) Start(ctx context.Context) error {
	l.startOnce.Do(func() {
		err := l.startInternal(ctx)
		l.mu.Lock()
		l.startErr = err
		l.mu.Unlock()
	})
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.startErr
}

// startInternal runs the one-shot startup sequence. It is separated from Start
// so the sync.Once result is stored exactly once.
func (l *Lifecycle) startInternal(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	// Tie the automatic drain watcher to the caller's context while keeping a
	// cancel handle that terminal stop sequences can use to reap the watcher.
	l.lifeCtx, l.lifeCancel = context.WithCancel(ctx)

	if err := l.openListeners(l.lifeCtx); err != nil {
		l.rollbackListeners()
		l.failStartup(err)
		l.lifeCancel()
		return err
	}

	if l.cfg.BeforeServeFunc != nil {
		if err := l.cfg.BeforeServeFunc(l.server); err != nil {
			l.rollbackListeners()
			l.failStartup(err)
			l.lifeCancel()
			return err
		}
	}

	l.mu.Lock()
	l.phase = PhaseRunning
	close(l.readyCh)
	onRunning := l.cfg.OnRunning
	l.mu.Unlock()

	if onRunning != nil {
		onRunning(l)
	}

	l.launchServeLoops()

	if l.cfg.GracefulTimeout >= 0 {
		l.autoWg.Add(1)
		go l.watchContext()
	}
	return nil
}

// Run starts the lifecycle and blocks until all accept loops have exited and
// the deterministic drain has completed. Cancellation of ctx triggers the
// configured graceful shutdown, exactly like the historical
// [StartConfig.Start] blocking call. It returns the first non-
// [http.ErrServerClosed] serve error, or nil after a clean stop.
func (l *Lifecycle) Run(ctx context.Context) error {
	if err := l.Start(ctx); err != nil {
		return err
	}

	serveErr := l.waitServeLoops()

	if l.cfg.GracefulTimeout >= 0 {
		timeout := l.cfg.GracefulTimeout
		if timeout == 0 {
			timeout = defaultGracefulTimeout
		}
		drainCtx, cancel := context.WithTimeout(context.Background(), timeout)
		l.Shutdown(drainCtx)
		cancel()
		l.autoWg.Wait()
	}
	return serveErr
}

// watchContext waits for the Start context (or the lifecycle cancel handle) to
// end and then runs the idempotent drain with the configured timeout.
func (l *Lifecycle) watchContext() {
	defer l.autoWg.Done()
	<-l.lifeCtx.Done()

	timeout := l.cfg.GracefulTimeout
	if timeout == 0 {
		timeout = defaultGracefulTimeout
	}
	drainCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	l.Shutdown(drainCtx)
}

// Shutdown gracefully stops the server. It first closes every listener so no
// new connection is accepted, then closes idle connections and waits for
// already-accepted requests to finish within ctx's deadline.
//
// Shutdown is idempotent and safe for concurrent and repeated calls: the drain
// runs exactly once; the first call drives it with its ctx and returns the
// [DrainOutcome]; every later call (including duplicate signal delivery)
// joins the same drain and receives the cached outcome. If a joining caller's
// ctx expires while the single drain is still running, it gets a join timeout
// outcome without canceling the authoritative drain.
//
// A nil error / Completed result means natural completion; a TimedOut result
// (Err wrapping [context.DeadlineExceeded]) means the forced deadline cut the
// drain short. Active requests are never forcibly killed by Shutdown.
func (l *Lifecycle) Shutdown(ctx context.Context) DrainOutcome {
	if ctx == nil {
		ctx = context.Background()
	}

	l.mu.Lock()
	if l.stopDone == nil {
		l.stopDone = make(chan struct{})
		l.mu.Unlock()

		l.setPhase(PhaseDraining)
		outcome := l.drain(ctx)

		l.mu.Lock()
		l.result = outcome
		l.phase = PhaseStopped
		close(l.stopDone)
		l.mu.Unlock()

		// Release the context watcher so it does not outlive the stop.
		if l.lifeCancel != nil {
			l.lifeCancel()
		}
		return outcome
	}
	done := l.stopDone
	l.mu.Unlock()

	select {
	case <-done:
		return l.cachedOutcome()
	case <-ctx.Done():
		return DrainOutcome{Err: ctx.Err(), Duration: 0}
	}
}

// Close immediately closes all listeners and all active/idle connections, like
// [http.Server.Close]. It is idempotent and coordinates with an in-flight
// [Lifecycle.Shutdown]: a running graceful drain is accelerated by closing the
// connections and still publishes its outcome; when Close is the first stop
// operation it terminalizes the lifecycle with a ForceClosed outcome.
func (l *Lifecycle) Close() error {
	l.closeOnce.Do(func() {
		l.mu.Lock()
		stopAlreadyStarted := l.stopDone != nil
		l.mu.Unlock()

		var closeErr error
		if l.server != nil {
			closeErr = l.server.Close()
		}
		// Backstop for listeners not tracked by the http.Server yet (or owned
		// directly by this lifecycle). Double closes are harmless.
		l.mu.Lock()
		for _, ln := range l.listeners {
			_ = ln.Close()
		}
		l.mu.Unlock()

		l.mu.Lock()
		if !stopAlreadyStarted && l.stopDone == nil {
			l.stopDone = make(chan struct{})
			l.result = DrainOutcome{ForceClosed: true, Err: closeErr}
			l.phase = PhaseStopped
			close(l.stopDone)
		}
		l.closeErr = closeErr
		l.mu.Unlock()

		if l.lifeCancel != nil {
			l.lifeCancel()
		}
	})
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.closeErr
}

// Wait blocks until all accept loops have exited and returns the first
// non-[http.ErrServerClosed] serve error. It does not initiate a shutdown;
// call [Lifecycle.Shutdown] or [Lifecycle.Close] first (or use [Lifecycle.Run]).
func (l *Lifecycle) Wait() error {
	l.serveWg.Wait()
	return l.firstServeError()
}

// Result returns the cached outcome of the single stop sequence once it has
// completed. It blocks until the stop sequence finishes.
func (l *Lifecycle) Result() DrainOutcome {
	l.mu.Lock()
	done := l.stopDone
	l.mu.Unlock()
	if done != nil {
		<-done
	}
	return l.cachedOutcome()
}

func (l *Lifecycle) cachedOutcome() DrainOutcome {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.result
}

func (l *Lifecycle) setPhase(p LifecyclePhase) {
	l.mu.Lock()
	l.phase = p
	l.mu.Unlock()
}

func (l *Lifecycle) failStartup(err error) {
	l.mu.Lock()
	l.startErr = err
	l.phase = PhaseFailed
	l.mu.Unlock()
}

// openListeners opens every configured listener in order. On failure it closes
// any listener created by the failed spec itself; previously opened listeners
// remain in l.listeners and are closed by rollbackListeners.
func (l *Lifecycle) openListeners(ctx context.Context) error {
	for i := range l.cfg.Listeners {
		spec := l.cfg.Listeners[i]
		ln, err := l.openListener(ctx, spec)
		if err != nil {
			return err
		}
		l.mu.Lock()
		l.listeners = append(l.listeners, ln)
		l.mu.Unlock()

		if spec.AddrFunc != nil {
			spec.AddrFunc(ln.Addr())
		}
	}
	return nil
}

func (l *Lifecycle) openListener(ctx context.Context, spec ListenerConfig) (net.Listener, error) {
	if spec.Listener != nil {
		// Caller-owned/pre-created listener: used as-is, matching
		// StartConfig where a custom Listener bypasses address/TLS setup.
		return spec.Listener, nil
	}

	network := spec.Network
	if network == "" {
		network = "tcp"
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, network, spec.Address)
	if err != nil {
		return nil, err
	}

	if !spec.TLS {
		return ln, nil
	}

	tlsCfg, err := l.tlsConfig(spec)
	if err != nil {
		_ = ln.Close()
		return nil, err
	}
	return tls.NewListener(ln, tlsCfg), nil
}

// tlsConfig builds the *tls.Config for a TLS listener, loading certificate
// material when provided.
func (l *Lifecycle) tlsConfig(spec ListenerConfig) (*tls.Config, error) {
	cfg := spec.TLSConfig
	if cfg == nil {
		cfg = &tls.Config{
			MinVersion: tls.VersionTLS12,
			NextProtos: []string{"h2"},
		}
	}

	if spec.CertFile == nil && spec.KeyFile == nil {
		return cfg, nil
	}

	certFS := spec.CertFilesystem
	if certFS == nil {
		certFS = os.DirFS(".")
	}
	cert, err := filepathOrContent(spec.CertFile, certFS)
	if err != nil {
		return nil, err
	}
	key, err := filepathOrContent(spec.KeyFile, certFS)
	if err != nil {
		return nil, err
	}
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		return nil, err
	}
	cfg.Certificates = []tls.Certificate{pair}
	return cfg, nil
}

// rollbackListeners closes every listener opened by this lifecycle attempt.
// Close errors are best-effort: the causal startup error is returned to the
// caller unchanged.
func (l *Lifecycle) rollbackListeners() {
	l.mu.Lock()
	listeners := append([]net.Listener(nil), l.listeners...)
	l.listeners = nil
	l.mu.Unlock()
	for _, ln := range listeners {
		_ = ln.Close()
	}
}

func (l *Lifecycle) launchServeLoops() {
	l.mu.Lock()
	listeners := append([]net.Listener(nil), l.listeners...)
	l.mu.Unlock()

	for _, ln := range listeners {
		l.serveWg.Add(1)
		go func(listener net.Listener) {
			defer l.serveWg.Done()
			err := l.server.Serve(listener)
			l.mu.Lock()
			l.serveErrs = append(l.serveErrs, err)
			l.mu.Unlock()
		}(ln)
	}
}

func (l *Lifecycle) waitServeLoops() error {
	l.serveWg.Wait()
	return l.firstServeError()
}

func (l *Lifecycle) firstServeError() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, err := range l.serveErrs {
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	}
	return nil
}

// drain runs the single underlying graceful shutdown and classifies its
// result. The shutdown error callback (or logger fallback) is invoked here,
// exactly once per lifecycle because drain is only executed by the first
// Shutdown caller.
func (l *Lifecycle) drain(ctx context.Context) DrainOutcome {
	started := time.Now()
	var err error
	if l.server != nil {
		err = l.server.Shutdown(ctx)
	}
	outcome := DrainOutcome{
		Err:      err,
		Duration: time.Since(started),
	}
	switch {
	case err == nil:
		outcome.Completed = true
	case errors.Is(err, context.DeadlineExceeded):
		outcome.TimedOut = true
	case errors.Is(err, context.Canceled):
		outcome.Canceled = true
	}

	if err != nil {
		if l.cfg.OnShutdownError != nil {
			l.cfg.OnShutdownError(err)
		} else if l.logger != nil {
			l.logger.Error("failed to shut down server within given timeout", "error", err)
		}
	}
	return outcome
}

// serverLogger resolves the logger for a started handler, mirroring the
// historical StartConfig behavior: an *Echo instance contributes its logger;
// other handlers get a JSON logger on stdout.
func serverLogger(h http.Handler) *slog.Logger {
	if e, ok := h.(*Echo); ok && e.Logger != nil {
		return e.Logger
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, nil))
}

// newHTTPServer builds the baseline http.Server used by the lifecycle. The
// defaults match the historical StartConfig server (ReadTimeout guards against
// Slowloris; WriteTimeout is intentionally left unset for SSE/static flows).
func newHTTPServer(h http.Handler, logger *slog.Logger) *http.Server {
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(os.Stdout, nil))
	}
	return &http.Server{
		Handler:  h,
		ErrorLog: slog.NewLogLogger(logger.Handler(), slog.LevelError),
		// defaults for GoSec rule G112 // https://github.com/securego/gosec
		// G112 (CWE-400): Potential Slowloris Attack because ReadHeaderTimeout is not configured in the http.Server
		ReadTimeout: 30 * time.Second,
		// WriteTimeout is a max time allowed to write the response
		// IMPORTANT: set this to 0 when using Server-Sent-Events (SSE) or some larger duration when serving static files
		// WriteTimeout: 30 * time.Second,
	}
}
