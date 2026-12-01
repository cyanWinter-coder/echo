// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2026 LabStack LLC and Echo contributors

package middleware_test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/labstack/echo/v5/middleware"
	"github.com/stretchr/testify/require"
)

// This file covers the proxy disconnect/retry-safety contract:
//   - requests with a streamed, non-rewindable body are never retried after a
//     mid-stream upstream failure (the consumed body cannot be replayed);
//   - requests whose body can be rewound (GetBody) are retried with the full
//     payload;
//   - client cancellation is terminal and stops the retry loop;
//   - when either direction disconnects on a real socket, the proxy returns and
//     the upstream connection is closed;
//   - large responses keep flowing byte-for-byte and the error JSON format is
//     unchanged.

const discoTestTimeout = 5 * time.Second

type discoSequenceBalancer struct {
	targets []*middleware.ProxyTarget
	calls   atomic.Int64
}

func (b *discoSequenceBalancer) AddTarget(*middleware.ProxyTarget) bool { return true }
func (b *discoSequenceBalancer) RemoveTarget(string) bool               { return false }

func (b *discoSequenceBalancer) Next(*echo.Context) (*middleware.ProxyTarget, error) {
	n := b.calls.Add(1)
	idx := int(n - 1)
	if idx >= len(b.targets) {
		idx = len(b.targets) - 1
	}
	return b.targets[idx], nil
}

func discoTargetURL(t *testing.T, srv *httptest.Server) *middleware.ProxyTarget {
	t.Helper()
	u, err := url.Parse(srv.URL)
	require.NoError(t, err)
	return &middleware.ProxyTarget{Name: srv.URL, URL: u}
}

// discoEarlyCloseServer accepts a request, optionally reads a few body bytes,
// then aborts the connection without sending a response.
func discoEarlyCloseServer(t *testing.T, readBytes int64, hits *atomic.Int64, closed chan<- struct{}) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if readBytes > 0 {
			_, _ = io.CopyN(io.Discard, r.Body, readBytes)
		}
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		_ = conn.Close()
		if closed != nil {
			select {
			case closed <- struct{}{}:
			default:
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func discoRecordingServer(t *testing.T, hits *atomic.Int64) (*httptest.Server, chan []byte) {
	t.Helper()
	bodies := make(chan []byte, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		body, _ := io.ReadAll(r.Body)
		bodies <- body
		_, _ = io.WriteString(w, "recorded-ok")
	}))
	t.Cleanup(srv.Close)
	return srv, bodies
}

func discoWaitSignal(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(discoTestTimeout):
		t.Fatal(msg)
	}
}

func discoProxyServer(t *testing.T, cfg middleware.ProxyConfig, returned chan struct{}) *httptest.Server {
	t.Helper()
	e := echo.New()
	if returned != nil {
		e.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
			return func(c *echo.Context) error {
				defer func() {
					select {
					case returned <- struct{}{}:
					default:
					}
				}()
				return next(c)
			}
		})
	}
	e.Use(middleware.ProxyWithConfig(cfg))
	srv := httptest.NewServer(e)
	t.Cleanup(srv.Close)
	return srv
}

// A streamed POST body (httptest.NewRequest over a one-shot reader has no
// GetBody) must not be retried against the next target after the first
// upstream aborts mid-upload. The original 502 error format is returned.
func TestProxyDisco_NonReplayableBodyIsNotRetried(t *testing.T) {
	var badHits, goodHits atomic.Int64
	badClosed := make(chan struct{}, 1)
	bad := discoEarlyCloseServer(t, 64, &badHits, badClosed)
	good, goodBodies := discoRecordingServer(t, &goodHits)

	bal := &discoSequenceBalancer{targets: []*middleware.ProxyTarget{
		discoTargetURL(t, bad),
		discoTargetURL(t, good),
	}}
	filterCalls := atomic.Int64{}
	e := echo.New()
	e.Use(middleware.ProxyWithConfig(middleware.ProxyConfig{
		Balancer:   bal,
		RetryCount: 1,
		RetryFilter: func(*echo.Context, error) bool {
			filterCalls.Add(1)
			return true // even an always-retry filter cannot replay a consumed body
		},
	}))

	payload := bytes.Repeat([]byte("abcdefgh"), 32*1024) // 256 KiB
	req := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(payload))
	req.RemoteAddr = "198.51.100.10:1234"
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	require.Equal(t, http.StatusBadGateway, rec.Code)
	require.Equal(t, `{"message":"remote server unreachable, could not proxy request"}`+"\n", rec.Body.String())
	require.Equal(t, int64(1), bal.calls.Load(), "balancer must select exactly one target")
	require.Equal(t, int64(1), badHits.Load(), "first upstream must be attempted once")
	require.Equal(t, int64(0), goodHits.Load(), "non-replayable request must not reach the second target")
	select {
	case body := <-goodBodies:
		t.Fatalf("second upstream received a body: %d bytes", len(body))
	default:
	}
	discoWaitSignal(t, badClosed, "aborted upstream connection was not closed")
	require.Equal(t, int64(1), filterCalls.Load(), "RetryFilter is consulted once for the single failed attempt")
}

// With the default RetryFilter (retries every 502) and a higher RetryCount,
// a streamed body that the first attempt consumed still must not be retried.
func TestProxyDisco_DefaultFilterDoesNotRetryStreamedBody(t *testing.T) {
	var badHits, goodHits atomic.Int64
	bad := discoEarlyCloseServer(t, 64, &badHits, nil)
	good, goodBodies := discoRecordingServer(t, &goodHits)

	bal := &discoSequenceBalancer{targets: []*middleware.ProxyTarget{
		discoTargetURL(t, bad),
		discoTargetURL(t, good),
	}}
	var handledErr error
	e := echo.New()
	e.Use(middleware.ProxyWithConfig(middleware.ProxyConfig{
		Balancer:   bal,
		RetryCount: 2,
		ErrorHandler: func(_ *echo.Context, err error) error {
			handledErr = err
			return err
		},
	}))

	payload := bytes.Repeat([]byte("B"), 128*1024)
	req := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(payload))
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	require.Equal(t, http.StatusBadGateway, rec.Code)
	var httpErr *echo.HTTPError
	require.ErrorAs(t, handledErr, &httpErr)
	require.Equal(t, http.StatusBadGateway, httpErr.Code)
	require.Equal(t, int64(1), bal.calls.Load())
	require.Equal(t, int64(1), badHits.Load())
	require.Equal(t, int64(0), goodHits.Load())
	select {
	case body := <-goodBodies:
		t.Fatalf("second upstream received %d bytes despite non-replayable body", len(body))
	default:
	}
}

// A body with GetBody (http.NewRequest over an in-memory reader) is replayable:
// the failed first attempt is retried and the second upstream receives the
// complete payload.
func TestProxyDisco_ReplayableBodyIsRewoundAndRetried(t *testing.T) {
	var badHits, goodHits atomic.Int64
	bad := discoEarlyCloseServer(t, 0, &badHits, nil) // abort immediately
	good, goodBodies := discoRecordingServer(t, &goodHits)

	bal := &discoSequenceBalancer{targets: []*middleware.ProxyTarget{
		discoTargetURL(t, bad),
		discoTargetURL(t, good),
	}}
	e := echo.New()
	e.Use(middleware.ProxyWithConfig(middleware.ProxyConfig{
		Balancer:   bal,
		RetryCount: 1,
		// default RetryFilter retries 502, which the aborted first attempt produces
	}))

	payload := []byte("replay-me-please-" + strings.Repeat("Z", 4096))
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "/upload", bytes.NewReader(payload))
	require.NoError(t, err)
	req.RemoteAddr = "198.51.100.10:1234"
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "recorded-ok", rec.Body.String())
	require.Equal(t, int64(2), bal.calls.Load(), "replayable request is attempted on two targets")
	require.Equal(t, int64(1), goodHits.Load())
	select {
	case got := <-goodBodies:
		require.Equal(t, payload, got, "retried body must be rewound to the full original payload")
	case <-time.After(discoTestTimeout):
		t.Fatal("recording upstream did not receive the retried request")
	}
}

// Client cancellation (explicit request context cancel) is terminal even when
// RetryCount and an always-true RetryFilter would otherwise retry. The existing
// 499 error format is preserved and the upstream is contacted only once.
func TestProxyDisco_ClientCancelDoesNotRetry(t *testing.T) {
	releaseUpstream := make(chan struct{})
	var releaseOnce sync.Once
	closeRelease := func() { releaseOnce.Do(func() { close(releaseUpstream) }) }
	upstreamDone := make(chan struct{})
	upstreamStarted := make(chan struct{}, 1)
	var upstreamHits atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		select {
		case upstreamStarted <- struct{}{}:
		default:
		}
		<-releaseUpstream // block until the test releases it
		_, _ = w.Write([]byte("late"))
		close(upstreamDone)
	}))
	t.Cleanup(upstream.Close)
	t.Cleanup(func() {
		closeRelease()
		select {
		case <-upstreamDone:
		case <-time.After(discoTestTimeout):
		}
	})

	bal := &discoSequenceBalancer{targets: []*middleware.ProxyTarget{discoTargetURL(t, upstream)}}
	filterCalls := atomic.Int64{}
	e := echo.New()
	e.Use(middleware.ProxyWithConfig(middleware.ProxyConfig{
		Balancer:   bal,
		RetryCount: 2,
		RetryFilter: func(*echo.Context, error) bool {
			filterCalls.Add(1)
			return true
		},
	}))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	ctx, cancel := context.WithCancel(req.Context())
	req = req.WithContext(ctx)
	rec := httptest.NewRecorder()
	serveDone := make(chan struct{})
	go func() {
		e.ServeHTTP(rec, req)
		close(serveDone)
	}()
	discoWaitSignal(t, upstreamStarted, "proxy never reached the blocking upstream")
	cancel()

	select {
	case <-serveDone:
	case <-time.After(discoTestTimeout):
		t.Fatal("proxy did not return after client cancellation")
	}

	require.Equal(t, middleware.StatusCodeContextCanceled, rec.Code)
	require.Equal(t, `{"message":"client closed connection"}`+"\n", rec.Body.String())
	require.Equal(t, int64(1), bal.calls.Load(), "canceled request must not trigger another target selection")
	require.Equal(t, int64(1), upstreamHits.Load(), "upstream must be contacted only once")
	require.Equal(t, int64(1), filterCalls.Load(), "retry decision stops after the cancellation failure")

	closeRelease()
	discoWaitSignal(t, upstreamDone, "blocked upstream handler did not finish after release")
}

// Real TCP client cancels a large POST mid-upload while the upstream is still
// reading the body slowly. The proxy must return promptly and close the
// upstream connection (the upstream's read reaches EOF/error).
func TestProxyDisco_RawClientCancelClosesUpstream(t *testing.T) {
	var balCalls atomic.Int64
	upstreamReading := make(chan struct{}, 1)
	upstreamClosed := make(chan struct{}, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		select {
		case upstreamReading <- struct{}{}:
		default:
		}
		_, _ = io.Copy(io.Discard, rw) // ends when the proxy closes the upstream conn
		select {
		case upstreamClosed <- struct{}{}:
		default:
		}
	}))
	t.Cleanup(upstream.Close)

	u, err := url.Parse(upstream.URL)
	require.NoError(t, err)
	bal := &discoCountingBalancer{target: &middleware.ProxyTarget{URL: u}, calls: &balCalls}
	returned := make(chan struct{}, 1)
	psrv := discoProxyServer(t, middleware.ProxyConfig{
		Balancer:    bal,
		RetryCount:  2,
		RetryFilter: func(*echo.Context, error) bool { return true },
	}, returned)

	conn, err := net.Dial("tcp", psrv.Listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(discoTestTimeout)))
	_, err = fmt.Fprint(conn, "POST /upload HTTP/1.1\r\nHost: example.com\r\nContent-Length: 100000000\r\n\r\n")
	require.NoError(t, err)

	discoWaitSignal(t, upstreamReading, "upstream never started reading the proxied body")
	time.Sleep(150 * time.Millisecond)
	require.NoError(t, conn.Close()) // client cancels

	discoWaitSignal(t, returned, "proxy kept running after the client disconnected")
	discoWaitSignal(t, upstreamClosed, "upstream connection was not closed after client disconnect")
	require.Equal(t, int64(1), balCalls.Load(), "canceled request must not be retried over the socket path")
}

// The upstream aborts while the proxy is forwarding a large POST over a real
// socket. The non-replayable stream must not be retried; the client receives the
// unchanged 502 error and the aborted upstream connection is closed.
func TestProxyDisco_RawUpstreamEarlyCloseStopsRetry(t *testing.T) {
	var badHits, goodHits atomic.Int64
	badClosed := make(chan struct{}, 1)
	bad := discoEarlyCloseServer(t, 64, &badHits, badClosed)
	good, goodBodies := discoRecordingServer(t, &goodHits)

	bal := &discoSequenceBalancer{targets: []*middleware.ProxyTarget{
		discoTargetURL(t, bad),
		discoTargetURL(t, good),
	}}
	returned := make(chan struct{}, 1)
	psrv := discoProxyServer(t, middleware.ProxyConfig{
		Balancer:    bal,
		RetryCount:  1,
		RetryFilter: func(*echo.Context, error) bool { return true },
	}, returned)

	conn, err := net.Dial("tcp", psrv.Listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	const bodySize = 1 << 20
	_, err = fmt.Fprintf(conn, "POST /upload HTTP/1.1\r\nHost: example.com\r\nContent-Type: application/octet-stream\r\nContent-Length: %d\r\n\r\n", bodySize)
	require.NoError(t, err)

	payload := make([]byte, 32*1024)
	for i := range payload {
		payload[i] = 'Q'
	}
	var writeWG sync.WaitGroup
	writeWG.Add(1)
	go func() {
		defer writeWG.Done()
		written := 0
		for written < bodySize {
			n, werr := conn.Write(payload)
			written += n
			if werr != nil {
				return
			}
		}
	}()

	discoWaitSignal(t, returned, "proxy did not return after upstream early close")
	discoWaitSignal(t, badClosed, "aborted upstream connection was not closed")

	require.NoError(t, conn.SetReadDeadline(time.Now().Add(discoTestTimeout)))
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	require.NoError(t, err)
	respBody, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusBadGateway, resp.StatusCode)
	require.Equal(t, `{"message":"remote server unreachable, could not proxy request"}`+"\n", string(respBody))

	// Closing the client socket unblocks the body pump (the proxy already
	// answered and will not read the remainder of the upload).
	_ = conn.Close()
	pumpDone := make(chan struct{})
	go func() { writeWG.Wait(); close(pumpDone) }()
	select {
	case <-pumpDone:
	case <-time.After(discoTestTimeout):
		t.Fatal("client body pump did not stop after the proxy answered")
	}
	require.Equal(t, int64(1), bal.calls.Load())
	require.Equal(t, int64(1), badHits.Load())
	require.Equal(t, int64(0), goodHits.Load())
	select {
	case body := <-goodBodies:
		t.Fatalf("second upstream received %d bytes despite non-replayable failure", len(body))
	default:
	}
}

// Large responses must be copied intact (no buffering/rewrite change).
func TestProxyDisco_LargeResponseIntact(t *testing.T) {
	const size = 4 << 20
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte(i*7 + 1)
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", fmt.Sprintf("%d", size))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	t.Cleanup(upstream.Close)
	u, err := url.Parse(upstream.URL)
	require.NoError(t, err)

	e := echo.New()
	e.Use(middleware.ProxyWithConfig(middleware.ProxyConfig{
		Balancer: middleware.NewRoundRobinBalancer([]*middleware.ProxyTarget{{URL: u}}),
	}))

	t.Run("recorder", func(t *testing.T) {
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/big", nil))
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, payload, rec.Body.Bytes())
	})

	t.Run("real client over socket", func(t *testing.T) {
		proxy := httptest.NewServer(e)
		t.Cleanup(proxy.Close)
		client := &http.Client{Timeout: discoTestTimeout * 2}
		resp, err := client.Get(proxy.URL + "/big")
		require.NoError(t, err)
		defer resp.Body.Close()
		got, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, payload, got)
	})
}

type discoCountingBalancer struct {
	target *middleware.ProxyTarget
	calls  *atomic.Int64
}

func (b *discoCountingBalancer) AddTarget(*middleware.ProxyTarget) bool { return true }
func (b *discoCountingBalancer) RemoveTarget(string) bool               { return false }
func (b *discoCountingBalancer) Next(*echo.Context) (*middleware.ProxyTarget, error) {
	b.calls.Add(1)
	return b.target, nil
}
