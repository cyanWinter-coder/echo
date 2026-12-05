// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// zz1119DirectClient builds an HTTP client that never uses the ambient proxy
// environment (the feedback shells set HTTP_PROXY which would intercept
// loopback test URLs) and uses short dial timeouts.
func zz1119DirectClient(t *testing.T, tlsConfig *tls.Config) *http.Client {
	t.Helper()
	tr := &http.Transport{
		Proxy: nil, // direct connection only
		DialContext: (&net.Dialer{
			Timeout: 2 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2: false,
	}
	if tlsConfig != nil {
		tr.TLSClientConfig = tlsConfig
	}
	return &http.Client{Transport: tr, Timeout: 8 * time.Second}
}

func zz1119DoGet(client *http.Client, url string) (int, string, error) {
	resp, err := client.Get(url)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, "", err
	}
	return resp.StatusCode, string(body), nil
}

func zz1119Get(t *testing.T, client *http.Client, url string) (int, string) {
	t.Helper()
	code, body, err := zz1119DoGet(client, url)
	require.NoError(t, err, "GET %s", url)
	return code, body
}

// zz1119DialRefused polls until addr refuses TCP connections (listener closed)
// or the deadline elapses.
func zz1119DialRefused(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			lastErr = nil
			time.Sleep(10 * time.Millisecond)
			continue
		}
		lastErr = err
		return
	}
	require.FailNow(t, "expected listener at %s to be closed", "last dial error: %v", lastErr)
}

func zz1119DialAccepts(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.FailNow(t, "expected listener at %s to accept connections", addr)
}

func zz1119WaitPhase(t *testing.T, lc *Lifecycle, want LifecyclePhase) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if lc.Phase() == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	require.Equal(t, want, lc.Phase(), "lifecycle did not reach phase %s", want)
}

func zz1119NewEchoWithOK() *Echo {
	e := New()
	e.GET("/ok", func(c *Context) error {
		return c.String(http.StatusOK, "OK")
	})
	return e
}

// TestUID1119_OriginalRepro_MixedListenersPartialFailureThenRecovery is the
// end-to-end reproduction of the reported defect narrative:
//
//  1. A plain HTTP listener and a TLS listener are started as one atomic set.
//     The TLS certificate material is invalid, so startup fails AFTER the
//     plain listener was opened. The attempt must roll the plain listener back
//     (its port is closed) and report the original certificate error.
//  2. The same Echo handler then serves a healthy mixed plain+TLS set: ready
//     is reported only after both listeners are up and both protocols answer.
//  3. A cancellation-driven drain with a blocked in-flight request records a
//     deterministic forced-deadline outcome; repeated cancellation/shutdown do
//     not create a second drain or half-updated state.
//  4. After all of that the Echo instance still serves new requests.
func TestUID1119_OriginalRepro_MixedListenersPartialFailureThenRecovery(t *testing.T) {
	e := zz1119NewEchoWithOK()

	// A request that blocks until the test releases the gate; registered before
	// any listener starts so route mutation never races with serving.
	gate := make(chan struct{})
	entered := make(chan struct{}, 1)
	e.GET("/blocked", func(c *Context) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-gate
		return c.String(http.StatusOK, "drained-after-release")
	})

	// ---- Phase 1: partial startup failure must roll back opened resources ----
	var failedPlainAddr net.Addr
	failed := NewLifecycle(LifecycleConfig{
		Handler:         e,
		GracefulTimeout: time.Second,
		Listeners: []ListenerConfig{
			{
				Network: "tcp4",
				Address: "127.0.0.1:0",
				AddrFunc: func(addr net.Addr) {
					failedPlainAddr = addr
				},
			},
			{
				Network:  "tcp4",
				Address:  "127.0.0.1:0",
				TLS:      true,
				CertFile: "_fixture/certs/does-not-exist-cert.pem",
				KeyFile:  "_fixture/certs/key.pem",
			},
		},
	})

	startErr := failed.Start(context.Background())
	require.Error(t, startErr)
	assert.ErrorContains(t, startErr, "does-not-exist-cert.pem")
	assert.Equal(t, PhaseFailed, failed.Phase())
	require.NotNil(t, failedPlainAddr)
	zz1119DialRefused(t, failedPlainAddr.String())
	// Rollback is terminal for this manager; repeated stop operations are safe.
	_ = failed.Close()
	assert.NotPanics(t, func() { _ = failed.Shutdown(context.Background()) })

	// The Echo instance itself was never mutated by the failed attempt and can
	// still dispatch requests in-process.
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ok", nil))
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "OK", rec.Body.String())

	// ---- Phase 2: healthy mixed plain + TLS set, ready after ALL listeners ----
	var (
		mu        sync.Mutex
		readyAddr []net.Addr
	)
	var shutdownCalls atomic.Int32
	healthy := NewLifecycle(LifecycleConfig{
		Handler:         e,
		GracefulTimeout: 200 * time.Millisecond,
		OnShutdownError: func(err error) {
			shutdownCalls.Add(1)
		},
		Listeners: []ListenerConfig{
			{
				Network: "tcp4",
				Address: "127.0.0.1:0",
				AddrFunc: func(addr net.Addr) {
					mu.Lock()
					readyAddr = append(readyAddr, addr)
					mu.Unlock()
				},
			},
			{
				Network:  "tcp4",
				Address:  "127.0.0.1:0",
				TLS:      true,
				CertFile: "_fixture/certs/cert.pem",
				KeyFile:  "_fixture/certs/key.pem",
				AddrFunc: func(addr net.Addr) {
					mu.Lock()
					readyAddr = append(readyAddr, addr)
					mu.Unlock()
				},
			},
		},
	})

	runCtx, cancelRun := context.WithCancel(context.Background())
	defer cancelRun()
	require.NoError(t, healthy.Start(runCtx))
	assert.Equal(t, PhaseRunning, healthy.Phase())

	select {
	case <-healthy.Ready():
	case <-time.After(2 * time.Second):
		t.Fatal("Ready was not closed after all listeners started")
	}

	mu.Lock()
	require.Len(t, readyAddr, 2)
	plainAddr := readyAddr[0].String()
	tlsAddr := readyAddr[1].String()
	mu.Unlock()
	assert.Len(t, healthy.Addresses(), 2)

	plainClient := zz1119DirectClient(t, nil)
	code, body := zz1119Get(t, plainClient, "http://"+plainAddr+"/ok")
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "OK", body)

	tlsClient := zz1119DirectClient(t, &tls.Config{InsecureSkipVerify: true})
	code, body = zz1119Get(t, tlsClient, "https://"+tlsAddr+"/ok")
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "OK", body)

	// ---- Phase 3: cancellation drains with a forced deadline, deterministically ----
	// The /blocked handler (registered above) blocks until the gate is released,
	// so the drain cannot finish naturally within the short GracefulTimeout.
	blockedClient := zz1119DirectClient(t, nil)
	reqDone := make(chan struct{})
	go func() {
		defer close(reqDone)
		resp, err := blockedClient.Get("http://" + plainAddr + "/blocked")
		if err != nil {
			return
		}
		defer resp.Body.Close()
		_, _ = io.ReadAll(resp.Body)
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("blocked handler was not entered")
	}

	cancelRun()
	cancelRun() // duplicate cancellation signal must be harmless

	zz1119WaitPhase(t, healthy, PhaseStopped)

	// The cached outcome of the context-triggered drain distinguishes the
	// forced deadline from natural completion.
	outcome := healthy.Shutdown(context.Background())
	assert.False(t, outcome.Completed)
	assert.True(t, outcome.TimedOut)
	assert.ErrorIs(t, outcome.Err, context.DeadlineExceeded)
	assert.Equal(t, int32(1), shutdownCalls.Load(), "shutdown error callback must run exactly once")

	// Repeated shutdown returns the same deterministic outcome and does not
	// run another drain/callback.
	for range 3 {
		again := healthy.Shutdown(context.Background())
		assert.Equal(t, outcome.TimedOut, again.TimedOut)
		assert.ErrorIs(t, again.Err, context.DeadlineExceeded)
	}
	assert.Equal(t, int32(1), shutdownCalls.Load())

	zz1119DialRefused(t, plainAddr)
	zz1119DialRefused(t, tlsAddr)

	// Let the accepted request finish after the forced deadline: Shutdown only
	// waits, it never kills in-flight requests.
	close(gate)
	select {
	case <-reqDone:
	case <-time.After(3 * time.Second):
		t.Fatal("in-flight request did not complete after gate release")
	}
	blockedClient.Transport.(*http.Transport).CloseIdleConnections()

	// ---- Phase 4: the Echo instance still serves subsequent requests ----
	recovery := NewLifecycle(LifecycleConfig{
		Handler:         e,
		GracefulTimeout: time.Second,
		Listeners: []ListenerConfig{{
			Network: "tcp4",
			Address: "127.0.0.1:0",
		}},
	})
	require.NoError(t, recovery.Start(context.Background()))
	recAddr := recovery.Addresses()[0].String()
	zz1119DialAccepts(t, recAddr)
	code, body = zz1119Get(t, zz1119DirectClient(t, nil), "http://"+recAddr+"/ok")
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "OK", body)
	res := recovery.Shutdown(context.Background())
	assert.True(t, res.Completed)
}

// TestUID1119_PartialStartupFailureBindErrorRollsBackPreviousListener covers the
// plain-listener variant of partial startup failure: the second listener fails
// at bind time and the first opened listener must be closed.
func TestUID1119_PartialStartupFailureBindErrorRollsBackPreviousListener(t *testing.T) {
	e := zz1119NewEchoWithOK()
	var firstAddr net.Addr
	lc := NewLifecycle(LifecycleConfig{
		Handler: e,
		Listeners: []ListenerConfig{
			{
				Network:  "tcp4",
				Address:  "127.0.0.1:0",
				AddrFunc: func(addr net.Addr) { firstAddr = addr },
			},
			{
				Network: "echo-uid1119-unknown-network",
				Address: ":0",
			},
		},
	})
	err := lc.Start(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown network echo-uid1119-unknown-network")
	assert.Equal(t, PhaseFailed, lc.Phase())
	require.NotNil(t, firstAddr)
	zz1119DialRefused(t, firstAddr.String())

	// A fresh lifecycle on the same Echo works immediately.
	ok := NewLifecycle(LifecycleConfig{Handler: e, Listeners: []ListenerConfig{{
		Network: "tcp4", Address: "127.0.0.1:0",
	}}})
	require.NoError(t, ok.Start(context.Background()))
	addr := ok.Addresses()[0].String()
	code, body := zz1119Get(t, zz1119DirectClient(t, nil), "http://"+addr+"/ok")
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "OK", body)
	assert.True(t, ok.Shutdown(context.Background()).Completed)
}

// TestUID1119_ShutdownNaturalCompletionVsForcedDeadline verifies the drain
// outcome classification through explicit idempotent Shutdown calls.
func TestUID1119_ShutdownNaturalCompletionVsForcedDeadline(t *testing.T) {
	t.Run("natural completion waits for accepted request", func(t *testing.T) {
		e := zz1119NewEchoWithOK()
		gate := make(chan struct{})
		entered := make(chan struct{}, 1)
		e.GET("/slow", func(c *Context) error {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-gate
			return c.String(http.StatusOK, "slow-ok")
		})

		lc := NewLifecycle(LifecycleConfig{Handler: e, Listeners: []ListenerConfig{{
			Network: "tcp4", Address: "127.0.0.1:0",
		}}})
		require.NoError(t, lc.Start(context.Background()))
		addr := lc.Addresses()[0].String()
		client := zz1119DirectClient(t, nil)

		done := make(chan string, 1)
		go func() {
			_, body, err := zz1119DoGet(client, "http://"+addr+"/slow")
			if err == nil {
				done <- body
			} else {
				done <- "ERROR:" + err.Error()
			}
		}()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("handler not entered")
		}

		go func() {
			time.Sleep(40 * time.Millisecond)
			close(gate)
		}()

		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		outcome := lc.Shutdown(shutdownCtx)
		assert.True(t, outcome.Completed, "expected natural drain, got %+v", outcome)
		assert.NoError(t, outcome.Err)
		assert.False(t, outcome.TimedOut)
		zz1119WaitPhase(t, lc, PhaseStopped)

		select {
		case body := <-done:
			assert.Equal(t, "slow-ok", body)
		case <-time.After(3 * time.Second):
			t.Fatal("request did not complete during drain")
		}

		// Repeated shutdown is idempotent and returns the same outcome.
		for range 2 {
			again := lc.Shutdown(context.Background())
			assert.True(t, again.Completed)
			assert.NoError(t, again.Err)
		}
		zz1119DialRefused(t, addr)
		client.Transport.(*http.Transport).CloseIdleConnections()
	})

	t.Run("forced deadline is classified and cached", func(t *testing.T) {
		e := zz1119NewEchoWithOK()
		gate := make(chan struct{})
		entered := make(chan struct{}, 1)
		var callbackCalls atomic.Int32
		var callbackErr error
		var cbMu sync.Mutex
		e.GET("/slow", func(c *Context) error {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-gate
			return c.String(http.StatusOK, "late")
		})

		lc := NewLifecycle(LifecycleConfig{
			Handler: e,
			OnShutdownError: func(err error) {
				callbackCalls.Add(1)
				cbMu.Lock()
				callbackErr = err
				cbMu.Unlock()
			},
			Listeners: []ListenerConfig{{
				Network: "tcp4", Address: "127.0.0.1:0",
			}},
		})
		require.NoError(t, lc.Start(context.Background()))
		addr := lc.Addresses()[0].String()
		client := zz1119DirectClient(t, nil)

		reqDone := make(chan struct{})
		go func() {
			defer close(reqDone)
			resp, err := client.Get("http://" + addr + "/slow")
			if err != nil {
				return
			}
			defer resp.Body.Close()
			_, _ = io.ReadAll(resp.Body)
		}()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("handler not entered")
		}

		deadlineCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		outcome := lc.Shutdown(deadlineCtx)
		cancel()
		assert.True(t, outcome.TimedOut)
		assert.False(t, outcome.Completed)
		assert.ErrorIs(t, outcome.Err, context.DeadlineExceeded)
		zz1119WaitPhase(t, lc, PhaseStopped)

		cbMu.Lock()
		require.Error(t, callbackErr)
		assert.ErrorIs(t, callbackErr, context.DeadlineExceeded)
		cbMu.Unlock()
		assert.Equal(t, int32(1), callbackCalls.Load())

		// Duplicate shutdown calls observe the cached forced outcome instead of
		// starting another wait or invoking the callback again.
		cached := lc.Shutdown(context.Background())
		assert.True(t, cached.TimedOut)
		assert.ErrorIs(t, cached.Err, context.DeadlineExceeded)
		assert.Equal(t, int32(1), callbackCalls.Load())

		zz1119DialRefused(t, addr)
		close(gate)
		select {
		case <-reqDone:
		case <-time.After(3 * time.Second):
			t.Fatal("blocked request did not finish after gate release")
		}
		client.Transport.(*http.Transport).CloseIdleConnections()
	})
}

// TestUID1119_ConcurrentRepeatedShutdownIsIdempotent hammers Shutdown from many
// goroutines and then mixes in Close; exactly one drain must happen.
func TestUID1119_ConcurrentRepeatedShutdownIsIdempotent(t *testing.T) {
	e := zz1119NewEchoWithOK()
	var callbackCalls atomic.Int32
	lc := NewLifecycle(LifecycleConfig{
		Handler:         e,
		OnShutdownError: func(error) { callbackCalls.Add(1) },
		Listeners: []ListenerConfig{{
			Network: "tcp4", Address: "127.0.0.1:0",
		}},
	})
	require.NoError(t, lc.Start(context.Background()))
	addr := lc.Addresses()[0].String()
	zz1119DialAccepts(t, addr)

	const n = 16
	var wg sync.WaitGroup
	outcomes := make([]DrainOutcome, n)
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			outcomes[i] = lc.Shutdown(context.Background())
		}(i)
	}
	close(start)
	wg.Wait()

	for i, out := range outcomes {
		assert.True(t, out.Completed, "outcome %d: %+v", i, out)
		assert.NoError(t, out.Err)
	}
	assert.Equal(t, PhaseStopped, lc.Phase())
	assert.Equal(t, int32(0), callbackCalls.Load())
	zz1119DialRefused(t, addr)

	assert.NotPanics(t, func() {
		_ = lc.Close()
		_ = lc.Close()
		_ = lc.Shutdown(context.Background())
	})
}

// TestUID1119_CloseForceStopsAndIsIdempotent checks the immediate-stop path
// and that Close/Shutdown mixing leaves a deterministic terminal state.
func TestUID1119_CloseForceStopsAndIsIdempotent(t *testing.T) {
	e := zz1119NewEchoWithOK()
	lc := NewLifecycle(LifecycleConfig{Handler: e, Listeners: []ListenerConfig{{
		Network: "tcp4", Address: "127.0.0.1:0",
	}}})
	require.NoError(t, lc.Start(context.Background()))
	addr := lc.Addresses()[0].String()
	code, body := zz1119Get(t, zz1119DirectClient(t, nil), "http://"+addr+"/ok")
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "OK", body)

	require.NoError(t, lc.Close())
	assert.Equal(t, PhaseStopped, lc.Phase())
	zz1119DialRefused(t, addr)
	require.NoError(t, lc.Close())
	out := lc.Shutdown(context.Background())
	assert.True(t, out.ForceClosed || out.Completed)
}

// TestUID1119_LegacyStartConfig_CancelAndDuplicateSignalKeepsCleanState runs the
// existing public StartConfig entry point through the refactored engine with a
// blocked request and duplicate cancellation, asserting the legacy error
// category (context.DeadlineExceeded via OnShutdownError) is preserved.
func TestUID1119_LegacyStartConfig_CancelAndDuplicateSignalKeepsCleanState(t *testing.T) {
	e := zz1119NewEchoWithOK()
	gate := make(chan struct{})
	entered := make(chan struct{}, 1)
	e.GET("/blocked", func(c *Context) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-gate
		return c.String(http.StatusOK, "legacy-done")
	})

	addrCh := make(chan string, 1)
	errCh := make(chan error, 1)
	shutdownErrCh := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &StartConfig{
		Address:         "127.0.0.1:0",
		ListenerNetwork: "tcp4",
		GracefulTimeout: 80 * time.Millisecond,
		OnShutdownError: func(err error) {
			select {
			case shutdownErrCh <- err:
			default:
			}
		},
		ListenerAddrFunc: func(addr net.Addr) {
			addrCh <- addr.String()
		},
	}
	go func() {
		errCh <- sc.Start(ctx, e)
	}()

	var addr string
	select {
	case addr = <-addrCh:
	case <-time.After(2 * time.Second):
		t.Fatal("listener addr callback never fired")
	}

	client := zz1119DirectClient(t, nil)
	reqDone := make(chan struct{})
	go func() {
		defer close(reqDone)
		resp, err := client.Get(fmt.Sprintf("http://%s/blocked", addr))
		if err != nil {
			return
		}
		defer resp.Body.Close()
		_, _ = io.ReadAll(resp.Body)
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("legacy handler not entered")
	}

	cancel()
	cancel() // duplicate signal

	select {
	case shutErr := <-shutdownErrCh:
		require.Error(t, shutErr)
		assert.True(t, errors.Is(shutErr, context.DeadlineExceeded), "got %v", shutErr)
	case <-time.After(3 * time.Second):
		t.Fatal("OnShutdownError was not called with the deadline error")
	}

	select {
	case startErr := <-errCh:
		assert.NoError(t, startErr)
	case <-time.After(3 * time.Second):
		t.Fatal("Start did not return after cancellation/drain")
	}

	zz1119DialRefused(t, addr)
	close(gate)
	select {
	case <-reqDone:
	case <-time.After(3 * time.Second):
		t.Fatal("legacy in-flight request did not complete")
	}
	client.Transport.(*http.Transport).CloseIdleConnections()

	// The Echo instance keeps serving after the stopped legacy server: start a
	// fresh ephemeral StartConfig on the same Echo and verify a 200.
	recovery := &StartConfig{Address: "127.0.0.1:0", ListenerNetwork: "tcp4", GracefulTimeout: time.Second}
	recErr := make(chan error, 1)
	recAddrCh := make(chan string, 1)
	recovery.ListenerAddrFunc = func(a net.Addr) { recAddrCh <- a.String() }
	recCtx, recCancel := context.WithCancel(context.Background())
	defer recCancel()
	go func() { recErr <- recovery.Start(recCtx, e) }()
	var recAddr string
	select {
	case recAddr = <-recAddrCh:
	case <-time.After(2 * time.Second):
		t.Fatal("recovery listener did not start")
	}
	code, body := zz1119Get(t, zz1119DirectClient(t, nil), "http://"+recAddr+"/ok")
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "OK", body)
	recCancel()
	select {
	case err := <-recErr:
		assert.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("recovery Start did not return after cancel")
	}
}

// TestUID1119_GenericContextStillWorks guards the generic context helpers that
// must remain compatible with the lifecycle changes.
func TestUID1119_GenericContextStillWorks(t *testing.T) {
	e := New()
	e.GET("/generic", func(c *Context) error {
		v, err := ContextGet[string](c, "uid1119-key")
		if err != nil {
			return err
		}
		return c.String(http.StatusOK, v)
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/generic", nil)
	c := e.NewContext(req, rec)
	c.Set("uid1119-key", "generic-ok")
	v, err := ContextGetOr(c, "uid1119-key", "default")
	require.NoError(t, err)
	assert.Equal(t, "generic-ok", v)

	missing, err := ContextGet[string](c, "absent")
	assert.Equal(t, "", missing)
	assert.ErrorIs(t, err, ErrNonExistentKey)
	typed, err := ContextGet[int](c, "uid1119-key")
	assert.Equal(t, 0, typed)
	assert.ErrorIs(t, err, ErrInvalidKeyType)
}
