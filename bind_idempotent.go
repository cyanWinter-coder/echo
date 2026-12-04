// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"errors"
	"net/http"
	"sync"
	"time"
)

// HeaderIdempotencyKey is the default request header carrying a client-generated
// idempotency key, as used by common payment and REST APIs.
const HeaderIdempotencyKey = "Idempotency-Key"

// Bind outcome states stored by an IdempotencyStore.
const (
	// IdempotencyInFlight marks a request that started but has neither been
	// confirmed nor cancelled. A concurrent attempt with the same key sees it.
	IdempotencyInFlight = "in_flight"
	// IdempotencyConfirmed marks a request whose atomic bind succeeded and was
	// published. Confirmed entries are immutable.
	IdempotencyConfirmed = "confirmed"
	// IdempotencyCancelled marks a request whose bind was abandoned (client
	// disconnect or deadline). Retrying the same key is allowed and starts a
	// fresh attempt.
	IdempotencyCancelled = "cancelled"
)

// ErrBindDuplicate is returned by BindIdempotent when the same idempotency key
// is already in flight. It is a 409 so handlers can tell retries apart from
// validation failures and cancellation.
var ErrBindDuplicate = &HTTPError{
	Code:    http.StatusConflict,
	Message: "a request with the same idempotency key is already being processed",
}

// IdempotencyRecord is the persisted outcome of one idempotency key.
type IdempotencyRecord struct {
	// State is one of the Idempotency* constants.
	State string
	// Value holds the confirmed bound result. It is nil for in-flight and
	// cancelled attempts.
	Value any
	// Err holds the binding error that ended a finished attempt. It is nil on
	// success and for in-flight attempts.
	Err error
	// createdAt drives lazy TTL eviction.
	createdAt time.Time
}

// IdempotencyLease represents one attempt to process a key. Exactly one of
// Confirm or Cancel must be called when the attempt finishes; leaving a lease
// un-finalized keeps the key in-flight until its TTL expires.
type IdempotencyLease interface {
	// Confirm publishes the successful result and makes the key replayable.
	Confirm(value any)
	// Cancel records that the attempt was abandoned (e.g. ErrBindCancelled) so
	// a later retry with the same key can run again.
	Cancel(err error)
}

// IdempotencyStore coordinates duplicate submissions by idempotency key.
// Implementations must be safe for concurrent use. MemoryIdempotencyStore is
// the provided in-process implementation; custom implementations can back the
// same interface with Redis or a database for multi-instance deployments.
type IdempotencyStore interface {
	// Begin registers an attempt for key. It returns the current record and a
	// lease when the caller owns the attempt, or an existing record with a nil
	// lease when:
	//   - a confirmed record exists (replay; the stored result is authoritative),
	//   - an in-flight record exists (duplicate; callers usually return 409),
	//   - a cancelled record exists, in which case it is replaced by a fresh
	//     in-flight attempt and a non-nil lease is returned.
	Begin(key string) (*IdempotencyRecord, IdempotencyLease)
}

// MemoryIdempotencyStore is the default in-process IdempotencyStore. Expired
// entries are evicted lazily on access, so no background goroutine is started.
type MemoryIdempotencyStore struct {
	// TTL bounds how long confirmed and in-flight records survive. A zero TTL
	// keeps records forever.
	TTL time.Duration

	mu      sync.Mutex
	records map[string]*IdempotencyRecord
}

// memoryLease is the lease handed out by MemoryIdempotencyStore.Begin.
type memoryLease struct {
	store *MemoryIdempotencyStore
	key   string
}

func (l *memoryLease) Confirm(value any) {
	l.store.finish(l.key, IdempotencyRecord{
		State:     IdempotencyConfirmed,
		Value:     value,
		createdAt: l.store.now(),
	})
}

func (l *memoryLease) Cancel(err error) {
	l.store.cancel(l.key, err)
}

func (s *MemoryIdempotencyStore) now() time.Time { return time.Now() }

func (s *MemoryIdempotencyStore) finish(key string, rec IdempotencyRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.records == nil {
		s.records = make(map[string]*IdempotencyRecord)
	}
	// A confirmed record is authoritative: never overwrite it, so an
	// un-finished or cancelled attempt cannot pollute confirmed state.
	if existing, ok := s.records[key]; ok && existing.State == IdempotencyConfirmed {
		return
	}
	stored := rec
	s.records[key] = &stored
}

// cancel releases the key so a later retry with the same idempotency key can
// run again. Cancelled and rejected attempts must not occupy the key, otherwise
// a recoverable failure would look like a permanent duplicate. The confirmed
// state is still protected: cancelling never removes or replaces it.
func (s *MemoryIdempotencyStore) cancel(key string, _ error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.records[key]; ok && existing.State == IdempotencyConfirmed {
		return
	}
	delete(s.records, key)
}

// Begin implements IdempotencyStore.
func (s *MemoryIdempotencyStore) Begin(key string) (*IdempotencyRecord, IdempotencyLease) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.records == nil {
		s.records = make(map[string]*IdempotencyRecord)
	}

	now := s.now()
	if existing, ok := s.records[key]; ok {
		if s.TTL > 0 && now.Sub(existing.createdAt) > s.TTL {
			delete(s.records, key)
		} else {
			switch existing.State {
			case IdempotencyCancelled:
				// The previous attempt never confirmed: allow a clean retry.
				break
			default:
				// confirmed (replay) or in-flight (duplicate)
				return existing, nil
			}
		}
	}

	rec := &IdempotencyRecord{State: IdempotencyInFlight, createdAt: now}
	s.records[key] = rec
	return rec, &memoryLease{store: s, key: key}
}

// IdempotencyKey returns the request's idempotency key. It reads the
// Idempotency-Key header by default; an empty string means the request does not
// participate in duplicate protection.
func (c *Context) IdempotencyKey() string {
	return c.Request().Header.Get(HeaderIdempotencyKey)
}

// IdempotentResult is the distinguishable outcome of a BindIdempotent call.
type IdempotentResult[T any] struct {
	// Value is the bound result. It is populated on success and on replay of a
	// confirmed attempt.
	Value T
	// Replay is true when the key was already confirmed and the stored value is
	// returned without touching the request body.
	Replay bool
	// State is one of the Idempotency* constants describing what happened.
	State string
}

// BindIdempotent combines AtomicBinder with an IdempotencyStore so that normal
// success, active cancellation and duplicate submission each produce a
// distinguishable, recoverable result:
//
//   - first success: the shadow is atomically swapped in, the lease is
//     confirmed and (value, State=confirmed, Replay=false) is returned;
//   - replay of a confirmed key: the stored value is returned with
//     Replay=true and the request body is not consumed again;
//   - concurrent in-flight key: ErrBindDuplicate (409) is returned;
//   - cancellation: the lease is marked cancelled (the target stays untouched)
//     and the wrapped context error is returned, so retrying the same key is
//     permitted;
//   - validation failure: *BindErrors is returned without confirming, leaving
//     the key free for a corrected retry.
//
// An empty key skips the store and behaves exactly like BindAtomic.
func BindIdempotent[T any](c *Context, store IdempotencyStore, key string) (IdempotentResult[T], error) {
	var result IdempotentResult[T]
	if key == "" {
		value, err := BindAtomic[T](c)
		if err != nil {
			return result, err
		}
		result.Value = value
		result.State = IdempotencyConfirmed
		return result, nil
	}

	rec, lease := store.Begin(key)
	if lease == nil {
		switch rec.State {
		case IdempotencyConfirmed:
			// Authoritative replay: no rebinding, no body consumption.
			value, _ := rec.Value.(T)
			result.Value = value
			result.State = IdempotencyConfirmed
			result.Replay = true
			return result, rec.Err
		default:
			// In-flight duplicate: nothing about this attempt is confirmed.
			result.State = IdempotencyInFlight
			return result, ErrBindDuplicate
		}
	}

	value, err := BindAtomic[T](c)
	if err != nil {
		if errors.Is(err, ErrBindCancelled) {
			// Abandoned attempt: keep the key recoverable for a retry.
			lease.Cancel(err)
			result.State = IdempotencyCancelled
			return result, err
		}
		// Validation failures do not occupy the key; cancel the in-flight marker
		// so the corrected request can reuse it.
		lease.Cancel(err)
		return result, err
	}

	lease.Confirm(value)
	result.Value = value
	result.State = IdempotencyConfirmed
	return result, nil
}
