// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package middleware

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"runtime"
	"sync"
	"time"

	"github.com/labstack/echo/v5"
)

// ContextTimeoutConfig defines the config for ContextTimeout middleware.
type ContextTimeoutConfig struct {
	// Skipper defines a function to skip middleware.
	Skipper Skipper

	// ErrorHandler is a function when error arises in middeware execution.
	ErrorHandler func(c *echo.Context, err error) error

	// Timeout configures a timeout for the middleware
	Timeout time.Duration
}

// ContextTimeout returns a middleware which returns error (503 Service Unavailable error) to client
// when underlying method returns context.DeadlineExceeded error or the handler runs longer than
// the configured timeout.
//
// The middleware gives the request a single completion state: the handler chain runs in a
// supervised goroutine and the timeout/cancellation deadline races the chain completion.
// Whichever terminal event wins produces the one and only error exit. Work that keeps running
// after the timeout (the timeout does not stop the handler) can no longer append to the
// committed response, and a panic from the still-running chain is contained and reported
// instead of triggering a second error write or crashing the process. A handler that finishes
// before the deadline is unaffected and its complete response is delivered.
func ContextTimeout(timeout time.Duration) echo.MiddlewareFunc {
	return ContextTimeoutWithConfig(ContextTimeoutConfig{Timeout: timeout})
}

// ContextTimeoutWithConfig returns a Timeout middleware with config.
func ContextTimeoutWithConfig(config ContextTimeoutConfig) echo.MiddlewareFunc {
	return toMiddlewareOrPanic(config)
}

// ToMiddleware converts Config to middleware.
func (config ContextTimeoutConfig) ToMiddleware() (echo.MiddlewareFunc, error) {
	if config.Timeout == 0 {
		return nil, errors.New("timeout must be set")
	}
	if config.Skipper == nil {
		config.Skipper = DefaultSkipper
	}
	if config.ErrorHandler == nil {
		config.ErrorHandler = func(c *echo.Context, err error) error {
			if err != nil && errors.Is(err, context.DeadlineExceeded) {
				return echo.ErrServiceUnavailable.Wrap(err)
			}
			return err
		}
	}

	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			if config.Skipper(c) {
				// Skipped middleware keeps the original, fully synchronous execution: the
				// returned error is the handler's error and the caller waits for completion.
				return next(c)
			}

			timeoutContext, cancel := context.WithTimeout(c.Request().Context(), config.Timeout)
			defer cancel()

			c.SetRequest(c.Request().WithContext(timeoutContext))

			// completion is the unique terminal state of this request. Exactly one event
			// (chain result, timeout/cancellation or a chain panic) can claim it; losing
			// events are observed for logging but never produce another response exit.
			completion := newRequestCompletion()

			// Route every response write through a concurrency-safe gate. The framework seals
			// the writer chain after the single error/response exit, after which late writes
			// from an outliving handler are dropped.
			writer := &gatedResponseWriter{ResponseWriter: c.Response()}
			c.SetResponse(writer)

			// Capture the logger and path before the supervised goroutine starts: the Context
			// is pooled and may be reset/reused once this middleware returns.
			logger := c.Logger()
			routePath := c.Path()

			type chainOutcome struct {
				err   error
				panic any
			}
			// Buffered so the supervised goroutine never blocks on delivering its outcome even
			// when the request goroutine has already taken the timeout exit.
			outcomes := make(chan chainOutcome, 1)

			go func() {
				defer func() {
					if recovered := recover(); recovered != nil {
						panicErr := panicValueToError(recovered)
						if completion.tryFinish(panicErr) {
							// The panic won the completion race. Hand it to the request
							// goroutine so it can be re-panicked into an outer Recover
							// middleware / net/http recovery through the normal path.
							outcomes <- chainOutcome{panic: recovered}
							return
						}
						// Timeout or cancellation already owned the single error exit. The
						// panic is late and must not write another error response; contain it
						// and leave a log trail.
						logger.Error("echo: recovered panic in handler after timeout completion",
							"panic", fmt.Sprint(recovered),
							"path", routePath,
							"stack", string(captureStack()),
						)
					}
				}()

				err := next(c)
				if completion.tryFinish(err) {
					outcomes <- chainOutcome{err: err}
					return
				}
				if err != nil {
					logger.Error("echo: handler returned error after timeout completion",
						"error", err,
						"path", routePath,
					)
				}
			}()

			select {
			case outcome := <-outcomes:
				if outcome.panic != nil {
					// Re-panic in the request goroutine. An outer middleware.Recover (or the
					// net/http server recovery) then handles the panic exactly as in a
					// non-timeout request, producing the single error exit.
					panic(outcome.panic)
				}
				return config.ErrorHandler(c, outcome.err)
			case <-timeoutContext.Done():
				// Prefer a chain outcome that is already queued at the same instant so a
				// handler that finished right at the deadline keeps its original result.
				select {
				case outcome := <-outcomes:
					if outcome.panic != nil {
						panic(outcome.panic)
					}
					return config.ErrorHandler(c, outcome.err)
				default:
				}

				// Timeout (DeadlineExceeded) or request cancellation (Canceled) wins. The
				// context error is the original cause and stays recognizable to the
				// configured ErrorHandler and the centralized error handler via errors.Is.
				completion.tryFinish(timeoutContext.Err())
				return config.ErrorHandler(c, timeoutContext.Err())
			}
		}
	}, nil
}

// requestCompletion is the unique completion state of a ContextTimeout
// protected request. Its zero value is not usable; create it with
// newRequestCompletion.
type requestCompletion struct {
	mu   sync.Mutex
	done bool
	err  error
}

func newRequestCompletion() *requestCompletion {
	return &requestCompletion{}
}

// tryFinish claims the terminal state with the given cause. It returns true for
// the first caller (the unique winner); later calls are ignored and the winning
// cause is preserved.
func (q *requestCompletion) tryFinish(err error) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.done {
		return false
	}
	q.done = true
	q.err = err
	return true
}

// winner returns the winning terminal cause and whether completion was claimed.
func (q *requestCompletion) winner() (error, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.err, q.done
}

// gatedResponseWriter serializes writes to the underlying ResponseWriter and
// drops them after SealResponse is called. It is installed by ContextTimeout so
// that a handler goroutine which outlives the timeout cannot append content to a
// response that has already been committed and finalized.
type gatedResponseWriter struct {
	http.ResponseWriter

	mu     sync.Mutex
	sealed bool
}

// WriteHeader forwards the status code unless the request response is sealed.
func (w *gatedResponseWriter) WriteHeader(code int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sealed {
		return
	}
	w.ResponseWriter.WriteHeader(code)
}

// Write forwards the bytes unless the request response is sealed. After sealing
// it reports the full length as written so wrappers do not see a short write.
func (w *gatedResponseWriter) Write(b []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sealed {
		return len(b), nil
	}
	return w.ResponseWriter.Write(b)
}

// Flush flushes the underlying writer unless the response is sealed.
func (w *gatedResponseWriter) Flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sealed {
		return
	}
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
		return
	}
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

// Hijack delegates connection hijacking to the underlying writer.
func (w *gatedResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return http.NewResponseController(w.ResponseWriter).Hijack()
}

// SealResponse marks the gated writer as finalized; subsequent writes are
// discarded. Called by Echo's response finalization after the error handler.
func (w *gatedResponseWriter) SealResponse() {
	w.mu.Lock()
	w.sealed = true
	w.mu.Unlock()
}

// Unwrap exposes the underlying ResponseWriter for ResponseController and
// echo.UnwrapResponse.
func (w *gatedResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func panicValueToError(recovered any) error {
	if err, ok := recovered.(error); ok {
		return err
	}
	return fmt.Errorf("%v", recovered)
}

func captureStack() []byte {
	stack := make([]byte, 4<<10)
	length := runtime.Stack(stack, false)
	return stack[:length]
}
