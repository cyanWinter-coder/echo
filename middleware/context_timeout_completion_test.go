// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package middleware

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// waitSignal fails the test if ch does not close within d.
func waitSignal(t *testing.T, ch <-chan struct{}, d time.Duration, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(d):
		t.Fatalf("timed out waiting for %s", msg)
	}
}

// TestContextTimeoutCompletionSingleErrorExit reproduces the race where the
// timeout middleware has already produced the 503 error exit while the handler
// keeps running and writes to the response afterwards. The late write must be
// dropped: the client receives exactly one error response and no appended body.
func TestContextTimeoutCompletionSingleErrorExit(t *testing.T) {
	t.Parallel()

	e := echo.New()
	e.Logger = slog.New(&discardHandler{})

	var handledErr error
	e.HTTPErrorHandler = func(c *echo.Context, err error) {
		handledErr = err
		echo.DefaultHTTPErrorHandler(false)(c, err)
	}

	e.Use(Recover())
	e.Use(ContextTimeout(40 * time.Millisecond))

	// releaseLate unblocks the still-running handler only after ServeHTTP (and
	// therefore the error response + response sealing) has returned.
	releaseLate := make(chan struct{})
	lateWriteDone := make(chan struct{})
	handlerExited := make(chan struct{})

	e.GET("/", func(c *echo.Context) error {
		defer close(handlerExited)
		<-releaseLate

		// This write happens after the timeout error response was committed.
		_ = c.String(http.StatusOK, "LATE-BODY-FROM-BACKGROUND-HANDLER")
		close(lateWriteDone)
		return nil
	})

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	start := time.Now()
	e.ServeHTTP(rec, req)
	elapsed := time.Since(start)

	// The timeout exit must happen at the deadline, not wait for the handler
	// that is blocked on releaseLate.
	assert.Less(t, elapsed, time.Second, "timeout middleware should return at the deadline")

	// The original timeout cause must remain recognizable to the error handler.
	require.Error(t, handledErr)
	assert.True(t, errors.Is(handledErr, context.DeadlineExceeded),
		"error handler should receive an error wrapping context.DeadlineExceeded, got %v", handledErr)
	assert.Equal(t, http.StatusServiceUnavailable, echo.StatusCode(handledErr))

	// Exactly the single 503 error response was written.
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	assert.Equal(t, `{"message":"Service Unavailable"}`+"\n", rec.Body.String())
	assert.NotContains(t, rec.Body.String(), "LATE-BODY-FROM-BACKGROUND-HANDLER")

	// Let the outliving handler finish its late write and exit, then make sure
	// no further bytes were appended after sealing.
	close(releaseLate)
	waitSignal(t, lateWriteDone, 5*time.Second, "late handler write")
	waitSignal(t, handlerExited, 5*time.Second, "background handler exit")

	assert.Equal(t, `{"message":"Service Unavailable"}`+"\n", rec.Body.String())
	assert.NotContains(t, rec.Body.String(), "LATE-BODY-FROM-BACKGROUND-HANDLER")
}

// TestContextTimeoutCompletionLatePanicContained verifies that a panic from the
// handler execution which continues after the timeout exit is contained by the
// single-completion coordination: the test process survives and the panic does
// not reach the global Recover for a second error write.
func TestContextTimeoutCompletionLatePanicContained(t *testing.T) {
	t.Parallel()

	e := echo.New()
	e.Logger = slog.New(&discardHandler{})

	errorHandlerCalls := 0
	e.HTTPErrorHandler = func(c *echo.Context, err error) {
		errorHandlerCalls++
		echo.DefaultHTTPErrorHandler(false)(c, err)
	}

	// Recover is the global safety net, registered outside the timeout middleware.
	e.Use(Recover())
	e.Use(ContextTimeout(40 * time.Millisecond))

	releaseLate := make(chan struct{})
	lateWorkDone := make(chan struct{})
	handlerExited := make(chan struct{})

	e.GET("/", func(c *echo.Context) error {
		defer close(handlerExited)
		<-releaseLate

		_ = c.String(http.StatusOK, "LATE-BODY")
		close(lateWorkDone)

		// Panic in the still-running handler after the timeout response went out.
		panic("late background handler panic")
	})

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	assert.Equal(t, `{"message":"Service Unavailable"}`+"\n", rec.Body.String())
	assert.Equal(t, 1, errorHandlerCalls, "the centralized error handler must run exactly once")

	close(releaseLate)
	waitSignal(t, lateWorkDone, 5*time.Second, "late handler work")
	waitSignal(t, handlerExited, 5*time.Second, "panicking background handler exit")

	// The late write was suppressed and the late panic produced no second response.
	assert.Equal(t, `{"message":"Service Unavailable"}`+"\n", rec.Body.String())
	assert.Equal(t, 1, errorHandlerCalls)
}

// TestContextTimeoutCompletionPanicBeforeTimeout goes through the normal panic
// path: a panic before the deadline is recovered by the global Recover and the
// original panic value (an Echo HTTPError) stays identifiable to the error
// handler, producing exactly one error response.
func TestContextTimeoutCompletionPanicBeforeTimeout(t *testing.T) {
	t.Parallel()

	e := echo.New()
	e.Logger = slog.New(&discardHandler{})
	e.Use(Recover())
	e.Use(ContextTimeout(time.Second))

	e.GET("/", func(c *echo.Context) error {
		panic(echo.NewHTTPError(http.StatusTeapot, "original-teapot-error"))
	})

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	assert.NotPanics(t, func() {
		e.ServeHTTP(rec, req)
	})

	assert.Equal(t, http.StatusTeapot, rec.Code)
	assert.Equal(t, `{"message":"original-teapot-error"}`+"\n", rec.Body.String())
}

// TestContextTimeoutCompletionCancellationSingleExit verifies request
// cancellation (parent context canceled) is another terminal cause that yields
// exactly one error exit through the configured ErrorHandler.
func TestContextTimeoutCompletionCancellationSingleExit(t *testing.T) {
	t.Parallel()

	m := ContextTimeoutWithConfig(ContextTimeoutConfig{
		Timeout: 5 * time.Second,
		ErrorHandler: func(c *echo.Context, err error) error {
			if errors.Is(err, context.Canceled) {
				return echo.NewHTTPError(499, "client closed connection")
			}
			return err
		},
	})

	e := echo.New()
	e.Logger = slog.New(&discardHandler{})
	e.Use(Recover())
	e.Use(m)

	e.GET("/", func(c *echo.Context) error {
		<-c.Request().Context().Done()
		return c.Request().Context().Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx)
	rec := httptest.NewRecorder()

	go func() {
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()

	e.ServeHTTP(rec, req)

	assert.Equal(t, 499, rec.Code)
	assert.Equal(t, `{"message":"client closed connection"}`+"\n", rec.Body.String())
}

// TestContextTimeoutCompletionSlowRequestWithinDeadline ensures a handler that
// is slow but finishes before the timeout is not cut off: its own response is
// delivered completely and the middleware returns no error.
func TestContextTimeoutCompletionSlowRequestWithinDeadline(t *testing.T) {
	t.Parallel()

	m := ContextTimeout(300 * time.Millisecond)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	c := echo.New().NewContext(req, rec)

	err := m(func(c *echo.Context) error {
		time.Sleep(60 * time.Millisecond)
		return c.String(http.StatusOK, "slow-but-complete")
	})(c)

	assert.NoError(t, err)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "slow-but-complete", rec.Body.String())
}

// TestContextTimeoutCompletionGateSingleWinner exercises the unique completion
// state directly: only the first claim wins.
func TestContextTimeoutCompletionGateSingleWinner(t *testing.T) {
	t.Parallel()

	gate := newRequestCompletion()

	first := gate.tryFinish(context.DeadlineExceeded)
	assert.True(t, first)

	second := gate.tryFinish(nil)
	assert.False(t, second)

	winner, done := gate.winner()
	assert.True(t, done)
	assert.ErrorIs(t, winner, context.DeadlineExceeded)
}

// TestGatedResponseWriterSeals verifies the gate writer forwards writes until
// sealed and drops everything afterwards (including status writes).
func TestGatedResponseWriterSeals(t *testing.T) {
	t.Parallel()

	rec := httptest.NewRecorder()
	w := &gatedResponseWriter{ResponseWriter: rec}

	w.WriteHeader(http.StatusOK)
	n, err := w.Write([]byte("before-seal"))
	require.NoError(t, err)
	assert.Equal(t, 11, n)

	w.SealResponse()

	// Late header and body writes are suppressed and report full length.
	w.WriteHeader(http.StatusServiceUnavailable)
	n, err = w.Write([]byte("after-seal"))
	require.NoError(t, err)
	assert.Equal(t, 10, n)

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "before-seal", rec.Body.String())
}
