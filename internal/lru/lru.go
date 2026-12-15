// Package lru is an internal generic LRU cache used by atmos for
// bounded per-key state — identity caches, per-DID mutexes,
// per-DID rate limiters. Concurrency-safe; entries support an optional
// TTL and an optional pin count that vetoes eviction.
//
// Pinning matters when an entry's identity is what makes correctness
// hold (e.g. a [sync.Mutex] used to serialize work for a key).
// Evicting a pinned entry would let two callers acquire two different
// mutexes for the same key, breaking serialization. Pinned entries
// are skipped during eviction; if every entry is pinned the cache
// soft-overflows past its capacity until callers Unpin.
package lru

import (
	"sync"
	"time"
)

// Cache is a thread-safe size-bounded LRU with optional TTL and
// optional per-entry pinning.
type Cache[K comparable, V any] struct {
	mu       sync.Mutex
	capacity int
	ttl      time.Duration
	items    map[K]*entry[K, V]
	root     entry[K, V] // circular doubly-linked list sentinel: root.next = MRU, root.prev = LRU
	free     *entry[K, V]
	now      func() time.Time
}

// entry is a node in the intrusive LRU doubly-linked list.
type entry[K comparable, V any] struct {
	prev    *entry[K, V]
	next    *entry[K, V]
	key     K
	val     V
	expires time.Time // zero = never expires
	refs    int       // pin count; >0 vetoes eviction
}

// New constructs a Cache with the given capacity and optional TTL.
// Capacity values <1 are clamped to 1. A ttl of 0 disables expiration.
func New[K comparable, V any](capacity int, ttl time.Duration) *Cache[K, V] {
	if capacity < 1 {
		capacity = 1
	}
	c := &Cache[K, V]{
		capacity: capacity,
		ttl:      ttl,
		items:    make(map[K]*entry[K, V], min(capacity, 256)),
		now:      time.Now,
	}
	c.root.next = &c.root
	c.root.prev = &c.root
	return c
}

// Capacity returns the configured capacity. Pinned entries can push
// transient size above this watermark; see [Cache.Len].
func (c *Cache[K, V]) Capacity() int {
	return c.capacity
}

// Len returns the number of entries currently in the cache, including
// any soft-overflow caused by pinning.
func (c *Cache[K, V]) Len() int {
	c.mu.Lock()
	n := len(c.items)
	c.mu.Unlock()
	return n
}

// Get returns the cached value and true on hit, or zero and false on
// miss or expiry. A hit promotes the entry to most-recently-used.
func (c *Cache[K, V]) Get(key K) (V, bool) {
	c.mu.Lock()
	v, ok := c.getLocked(key)
	c.mu.Unlock()
	return v, ok
}

func (c *Cache[K, V]) getLocked(key K) (V, bool) {
	var zero V
	e, ok := c.items[key]
	if !ok {
		return zero, false
	}
	if c.ttl != 0 && c.now().After(e.expires) {
		c.removeLocked(e)
		return zero, false
	}
	c.moveToFront(e)
	return e.val, true
}

// Set stores val for key. Replaces any existing entry. Updates the
// LRU position to most-recently-used. Triggers eviction if size
// exceeds capacity.
//
// If an existing entry for key is pinned, Set updates the value but
// does not change the pin count.
func (c *Cache[K, V]) Set(key K, val V) {
	c.mu.Lock()

	if e, ok := c.items[key]; ok {
		e.val = val
		e.expires = c.expiryLocked()
		c.moveToFront(e)
		c.mu.Unlock()
		return
	}

	e := c.allocEntry(key, val, c.expiryLocked(), 0)
	c.pushFront(e)
	c.items[key] = e
	c.evictLocked()
	c.mu.Unlock()
}

// GetOrAdd returns the existing entry for key, or creates one by
// invoking factory under the cache's lock and inserting it. The
// returned bool is true when an existing entry was found, false when
// a new one was created. The factory must not call back into the
// same cache: it runs while the lock is held.
func (c *Cache[K, V]) GetOrAdd(key K, factory func() V) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if v, ok := c.getLocked(key); ok {
		return v, true
	}
	v := factory()
	e := c.allocEntry(key, v, c.expiryLocked(), 0)
	c.pushFront(e)
	c.items[key] = e
	c.evictLocked()
	return v, false
}

// Pin increments the refcount on key, vetoing eviction. Returns the
// value and true on hit, or the zero value and false if key is absent.
// A pinned entry stays in the cache until Unpin returns the count
// to zero AND the entry is selected for eviction.
//
// Hits do NOT promote the entry's LRU position — pinning is an
// orthogonal signal.
func (c *Cache[K, V]) Pin(key K) (V, bool) {
	c.mu.Lock()
	var zero V
	e, ok := c.items[key]
	if !ok {
		c.mu.Unlock()
		return zero, false
	}
	if c.ttl != 0 && c.now().After(e.expires) {
		c.removeLocked(e)
		c.mu.Unlock()
		return zero, false
	}
	e.refs++
	v := e.val
	c.mu.Unlock()
	return v, true
}

// PinOrAdd is GetOrAdd combined with Pin: returns (value, true) on hit
// or (newly-created value, false) on miss, with the pin count
// incremented in both cases. Use to atomically obtain-and-pin.
func (c *Cache[K, V]) PinOrAdd(key K, factory func() V) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if e, ok := c.items[key]; ok {
		if c.ttl == 0 || !c.now().After(e.expires) {
			c.moveToFront(e)
			e.refs++
			return e.val, true
		}
		c.removeLocked(e)
	}
	v := factory()
	e := c.allocEntry(key, v, c.expiryLocked(), 1)
	c.pushFront(e)
	c.items[key] = e
	c.evictLocked()
	return v, false
}

// Unpin decrements the refcount on key. Calling Unpin without a
// matching Pin is a usage error and panics: the cache is internal
// state and Pin/Unpin pairing is the caller's responsibility.
func (c *Cache[K, V]) Unpin(key K) {
	c.mu.Lock()
	e, ok := c.items[key]
	if !ok {
		c.mu.Unlock()
		// Entry was evicted while pinned? Impossible: eviction skips
		// pinned entries. If we get here it's a Pin/Unpin mismatch.
		panic("lru: Unpin of unknown key")
	}
	if e.refs <= 0 {
		c.mu.Unlock()
		panic("lru: Unpin without matching Pin")
	}
	e.refs--
	c.mu.Unlock()
}

// Delete removes the entry for key, if present. Pinned entries can be
// deleted: callers that hold a reference to the value (e.g. a *sync.Mutex)
// may continue to use it; the entry is just removed from the cache.
// This makes Delete a hard remove, not a soft one.
func (c *Cache[K, V]) Delete(key K) {
	c.mu.Lock()
	if e, ok := c.items[key]; ok {
		c.removeLocked(e)
	}
	c.mu.Unlock()
}

// SetNow overrides the wall clock used for TTL evaluation. For
// deterministic tests; not safe to call concurrently with Get/Set.
func (c *Cache[K, V]) SetNow(fn func() time.Time) {
	c.mu.Lock()
	c.now = fn
	c.mu.Unlock()
}

func (c *Cache[K, V]) allocEntry(key K, val V, expires time.Time, refs int) *entry[K, V] {
	if e := c.free; e != nil {
		c.free = nil
		e.key = key
		e.val = val
		e.expires = expires
		e.refs = refs
		return e
	}
	return &entry[K, V]{
		key:     key,
		val:     val,
		expires: expires,
		refs:    refs,
	}
}

func (c *Cache[K, V]) pushFront(e *entry[K, V]) {
	first := c.root.next
	e.prev = &c.root
	e.next = first
	first.prev = e
	c.root.next = e
}

func (c *Cache[K, V]) moveToFront(e *entry[K, V]) {
	if c.root.next == e {
		return
	}
	// Unlink e.
	e.prev.next = e.next
	e.next.prev = e.prev
	// Insert after root.
	first := c.root.next
	e.prev = &c.root
	e.next = first
	first.prev = e
	c.root.next = e
}

// evictLocked drops oldest unpinned entries until size is at or below
// capacity. If every entry past the watermark is pinned, the cache
// soft-overflows.
func (c *Cache[K, V]) evictLocked() {
	for len(c.items) > c.capacity {
		// Walk back→front, evict first unpinned candidate.
		var victim *entry[K, V]
		for e := c.root.prev; e != &c.root; e = e.prev {
			if e.refs == 0 {
				victim = e
				break
			}
		}
		if victim == nil {
			// All entries pinned; soft-overflow.
			return
		}
		c.removeLocked(victim)
	}
}

// removeLocked drops e from both the order list and the items map.
func (c *Cache[K, V]) removeLocked(e *entry[K, V]) {
	delete(c.items, e.key)
	e.prev.next = e.next
	e.next.prev = e.prev
	var zeroK K
	var zeroV V
	*e = entry[K, V]{key: zeroK, val: zeroV}
	if c.free == nil {
		c.free = e
	}
}

// expiryLocked computes the expiry timestamp for a fresh entry, or
// the zero time when TTL is disabled.
func (c *Cache[K, V]) expiryLocked() time.Time {
	if c.ttl == 0 {
		return time.Time{}
	}
	return c.now().Add(c.ttl)
}
