// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import "sync"

// RouteBatchRecord is the stored outcome of a completed keyed route batch.
type RouteBatchRecord struct {
	// Routes is the registered RouteInfo set; callers receive a Clone when replaying.
	Routes Routes
}

// RouteBatchLease represents one in-flight keyed batch attempt. Exactly one of Confirm or
// Cancel must be called when the attempt finishes. Confirm publishes the outcome for replay;
// Cancel releases the key so a failed or canceled operation can be retried.
type RouteBatchLease interface {
	Confirm(routes Routes)
	Cancel()
}

// RouteBatchStore coordinates duplicate and concurrent keyed route batches. Implementations must
// be safe for concurrent use. The default in-process MemoryRouteBatchStore is sufficient for
// a single Echo process; multi-instance deployments can supply a shared implementation.
type RouteBatchStore interface {
	// Lookup returns the confirmed record for key. The boolean is false when the key is
	// unknown or its batch is still in flight.
	Lookup(key string) (RouteBatchRecord, bool)
	// Begin reserves key for one attempt. It returns ErrRouteOperationInProgress when an
	// attempt for the key is already active.
	Begin(key string) (RouteBatchLease, error)
}

// MemoryRouteBatchStore is the default concurrency-safe in-process RouteBatchStore.
type MemoryRouteBatchStore struct {
	mu      sync.Mutex
	entries map[string]*memoryRouteBatchEntry
}

type memoryRouteBatchEntry struct {
	done bool
	rec  RouteBatchRecord
}

type memoryRouteBatchLease struct {
	store *MemoryRouteBatchStore
	key   string
	entry *memoryRouteBatchEntry
	once  sync.Once
}

// NewMemoryRouteBatchStore creates an empty MemoryRouteBatchStore ready for use.
func NewMemoryRouteBatchStore() *MemoryRouteBatchStore {
	return &MemoryRouteBatchStore{
		entries: make(map[string]*memoryRouteBatchEntry),
	}
}

// Lookup implements RouteBatchStore.
func (s *MemoryRouteBatchStore) Lookup(key string) (RouteBatchRecord, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.entries[key]
	if entry == nil || !entry.done {
		return RouteBatchRecord{}, false
	}
	return entry.rec, true
}

// Begin implements RouteBatchStore.
func (s *MemoryRouteBatchStore) Begin(key string) (RouteBatchLease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if entry := s.entries[key]; entry != nil {
		if entry.done {
			// A completed record should have been served by Lookup; treat the race as a
			// replayable duplicate rather than starting a second attempt.
			return nil, nil
		}
		return nil, ErrRouteOperationInProgress
	}
	entry := &memoryRouteBatchEntry{}
	s.entries[key] = entry
	return &memoryRouteBatchLease{store: s, key: key, entry: entry}, nil
}

// Confirm stores the successful outcome and marks the key complete.
func (l *memoryRouteBatchLease) Confirm(routes Routes) {
	l.once.Do(func() {
		l.store.mu.Lock()
		defer l.store.mu.Unlock()
		l.entry.done = true
		l.entry.rec = RouteBatchRecord{Routes: routes}
	})
}

// Cancel releases the reservation. The entry is removed only when this lease still owns it,
// so a stale lease can never delete a newer attempt's record.
func (l *memoryRouteBatchLease) Cancel() {
	l.once.Do(func() {
		l.store.mu.Lock()
		defer l.store.mu.Unlock()
		if l.store.entries[l.key] == l.entry {
			delete(l.store.entries, l.key)
		}
	})
}
