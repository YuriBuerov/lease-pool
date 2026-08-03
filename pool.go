package pool

import (
	"context"
	"sync"
	"time"
)

// Pool is a fixed-capacity, concurrency-safe pool of reusable items.
//
// The zero value is an empty, open pool: acquisitions block until the pool
// is closed or their context ends. A Pool must not be copied after first use.
type Pool[T any] struct {
	mu     sync.Mutex
	closed bool

	// capacity is the number of items supplied at construction; fixed for
	// the pool's lifetime.
	capacity int

	// items holds the currently available values in FIFO order.
	//
	// Invariant: items is non-empty only while no waiter is queued. Waiters
	// register only when no item is available, and returned items are handed
	// directly to the oldest waiter before ever touching this queue, so an
	// available item here implies the waiter queue is empty (no barging).
	items []T

	// head and tail form the FIFO queue of blocked acquirers; waiting is its
	// length, maintained by the queue helpers.
	head, tail *waiter[T]
	waiting    int

	// ordinary counts outstanding ordinary (Acquire/Release) leases.
	ordinary int

	// nextID is the last issued LeaseID; IDs start at 1 and are never reused.
	nextID LeaseID

	// leases holds the active TTL leases. Presence in this map is the
	// authoritative "active" state for a lease.
	leases map[LeaseID]*Lease[T]

	// newTimer lets tests substitute a deterministic timer implementation.
	// nil means time.AfterFunc.
	newTimer timerFactory

	// reclaimer, when non-nil, intercepts every item returning to the pool
	// (see WithReclaimer). Set only at construction, immutable afterwards,
	// and therefore readable without the lock.
	reclaimer func(T, ReclaimReason) (T, bool)

	// reclaiming counts in-flight reclamation callbacks; retired counts
	// slots the reclaimer removed permanently. Both guarded by mu, and both
	// terms of the conservation invariant:
	// items + ordinary + leases + reclaiming + retired == capacity.
	reclaiming int
	retired    int
}

// waiterState describes the terminal-or-queued state of a blocked acquirer.
// It is guarded by Pool.mu; a terminal state is written before the waiter's
// ready channel is closed, so a goroutine that has received from ready may
// read it without the lock.
type waiterState uint8

const (
	waiterQueued waiterState = iota
	waiterDelivered
	waiterClosed
)

type waiter[T any] struct {
	prev, next *waiter[T]

	// ready is closed exactly once, after state leaves waiterQueued.
	ready chan struct{}

	state waiterState

	withTTL bool
	ttl     time.Duration

	// Exactly one of item or lease is set on delivery, per withTTL.
	item  T
	lease *Lease[T]
}

// New creates a pool pre-filled with the given items.
//
// The slice is shallow-copied: later mutation or resizing of the caller's
// slice does not change pool membership, but values reachable through
// pointers, slices, or maps inside the elements remain shared. Duplicate and
// zero values are allowed and count as distinct capacity entries. New(nil)
// creates an open pool with capacity zero.
func New[T any](items []T) *Pool[T] {
	p := &Pool[T]{capacity: len(items)}

	if len(items) > 0 {
		p.items = make([]T, len(items))
		copy(p.items, items)
	}

	return p
}

// Acquire blocks until an item is free, then leases and returns it. If ctx is
// cancelled or its deadline passes first, it returns the zero value of T and
// ctx.Err(). If the pool is (or becomes) closed, it returns ErrPoolClosed;
// a closed pool takes precedence over an already-cancelled context.
//
// A successful call owns one lease that must be ended by exactly one Release
// of the item on the same pool. Cancelling ctx after the acquisition has
// committed does not revoke the item. Every error result carries the zero
// value of T; since a zero value can also be a valid item, callers must
// inspect the error, not the value. Passing a nil ctx panics.
func (p *Pool[T]) Acquire(ctx context.Context) (T, error) {
	item, _, err := p.acquire(ctx, 0, false)

	return item, err
}

// AcquireWithTTL is like Acquire but returns an identified lease that the
// pool automatically reclaims if the holder has not called Lease.Release
// within ttl of the acquisition committing. A non-positive ttl returns
// ErrInvalidTTL without consuming anything. ctx controls only the wait for
// an item; it has no effect on the lease once acquired.
//
// The returned lease must be ended only through Lease.Release, never through
// Pool.Release. After the TTL expires the item is made available to other
// acquirers even though the previous holder still has the Go value; see the
// package documentation for the stale-holder limitation.
func (p *Pool[T]) AcquireWithTTL(ctx context.Context, ttl time.Duration) (*Lease[T], error) {
	if ttl <= 0 {
		return nil, ErrInvalidTTL
	}

	_, lease, err := p.acquire(ctx, ttl, true)

	return lease, err
}

// acquire implements Acquire (withTTL false) and AcquireWithTTL (withTTL
// true). Exactly one of the item and lease results is meaningful on success.
func (p *Pool[T]) acquire(ctx context.Context, ttl time.Duration, withTTL bool) (T, *Lease[T], error) {
	var zero T

	if ctx == nil {
		panic("pool: nil context")
	}

	p.mu.Lock()

	if p.closed {
		p.mu.Unlock()

		return zero, nil, ErrPoolClosed
	}

	if err := ctx.Err(); err != nil {
		p.mu.Unlock()

		return zero, nil, err
	}

	if len(p.items) > 0 {
		item := p.takeItemLocked()

		if withTTL {
			lease := p.newLeaseLocked(item, ttl)
			p.mu.Unlock()

			return zero, lease, nil
		}

		p.ordinary++
		p.mu.Unlock()

		return item, nil, nil
	}

	w := &waiter[T]{ready: make(chan struct{}), withTTL: withTTL, ttl: ttl}
	p.enqueueWaiterLocked(w)
	p.mu.Unlock()

	select {
	case <-w.ready:
		// The terminal state was written under p.mu before ready was closed,
		// and the close happens-before this receive, so reading w without
		// the lock is safe here.
		if w.state == waiterClosed {
			return zero, nil, ErrPoolClosed
		}

		return w.item, w.lease, nil
	case <-ctx.Done():
		return p.settleCancelled(w, ctx)
	}
}

// settleCancelled resolves a waiter whose context ended. It re-checks the
// synchronized waiter state instead of trusting the select outcome: delivery
// or close may have committed concurrently with the cancellation, and a
// committed assignment must be returned to the caller, not leaked.
func (p *Pool[T]) settleCancelled(w *waiter[T], ctx context.Context) (T, *Lease[T], error) {
	var zero T

	p.mu.Lock()
	defer p.mu.Unlock()

	switch w.state {
	case waiterQueued:
		p.removeWaiterLocked(w)

		return zero, nil, ctx.Err()
	case waiterDelivered:
		return w.item, w.lease, nil
	default:
		return zero, nil, ErrPoolClosed
	}
}

// Release returns one ordinary, previously-acquired item to the pool. The
// item is handed directly to the oldest queued waiter, if any; otherwise it
// becomes available. Release never blocks beyond the pool mutex. After Close
// it is a prompt no-op.
//
// When the pool was built with WithReclaimer, the item instead passes
// through the reclaimer asynchronously and becomes available only after the
// callback returns it.
//
// Release is valid only for an item obtained from a successful Acquire on
// this pool and not yet released. Items from AcquireWithTTL must be returned
// through Lease.Release instead. The pool cannot detect every misuse for an
// arbitrary T, but a Release with no outstanding ordinary lease at all would
// provably exceed capacity and therefore panics.
func (p *Pool[T]) Release(item T) {
	p.mu.Lock()

	if p.closed {
		p.mu.Unlock()

		return
	}

	if p.ordinary == 0 {
		p.mu.Unlock()

		panic("pool: Release without a matching Acquire")
	}

	p.ordinary--

	p.reclaimLocked(item, ReclaimReleased)

	p.mu.Unlock()
}

// Close closes the pool. New acquisitions fail with ErrPoolClosed, all
// blocked waiters are woken with ErrPoolClosed, active TTL leases are
// invalidated (their Done channels close and their items are discarded), and
// remaining available items are dropped. Close does not wait for outstanding
// holders and does not call any method on T. It is safe to call concurrently
// and repeatedly; calls after the first are no-ops. A closed pool cannot be
// reopened.
//
// When the pool was built with WithReclaimer, the first Close additionally
// invokes the reclaimer synchronously, with reason ReclaimClosed, for every
// item the pool still owns, and returns only after those callbacks complete.
// It does not wait for released- or expired-path reclamations already in
// flight; when one finishes with a (value, true) result, the reclaimer is
// invoked once more with ReclaimClosed to dispose the value the closed pool
// can no longer accept.
func (p *Pool[T]) Close() {
	p.mu.Lock()

	if p.closed {
		p.mu.Unlock()

		return
	}

	p.closed = true

	for w := p.head; w != nil; {
		next := w.next

		w.prev, w.next = nil, nil

		w.state = waiterClosed

		close(w.ready)

		w = next
	}

	p.head, p.tail = nil, nil
	p.waiting = 0

	// Collect everything the pool still owns so a configured reclaimer can
	// dispose it once the critical section ends.
	var disposables []T
	if p.reclaimer != nil {
		disposables = append(disposables, p.items...)
	}

	var timers []leaseTimer

	for _, l := range p.leases {
		timers = append(timers, l.timer)
		close(l.done)

		if p.reclaimer != nil {
			disposables = append(disposables, l.value)
		}
	}

	// Keep pending disposals visible to Stats.Reclaiming while their
	// callbacks run below.
	p.reclaiming += len(disposables)

	p.leases = nil
	p.items = nil
	p.ordinary = 0

	p.mu.Unlock()

	// Stopping fired-but-blocked timers is only an optimization; their
	// callbacks find the pool closed and do nothing. Done outside the lock
	// to keep the critical section minimal.
	for _, t := range timers {
		t.Stop()
	}

	// Disposal callbacks run unlocked; their results are ignored because
	// nothing returns to a closed pool. Each disposal stays counted in
	// Stats.Reclaiming until its callback returns.
	for _, v := range disposables {
		p.reclaimer(v, ReclaimClosed)

		p.mu.Lock()
		p.reclaiming--
		p.mu.Unlock()
	}
}

// Stats is a point-in-time snapshot of pool occupancy.
//
// While the pool is open and callers follow the API contract,
// Available + OrdinaryLeases + TTLLeases + Reclaiming + Retired == Capacity.
// Capacity is fixed for the pool's lifetime; Capacity - Retired is the
// effective capacity remaining after reclaimer retirements. After Close, the
// occupancy counters drop to zero — Reclaiming last, once every callback,
// ReclaimClosed disposals included, has returned — while Capacity and
// Retired keep their values. Reclaiming == 0 with Closed set therefore
// means no reclaimer code is running for this pool.
type Stats struct {
	Capacity       int  // number of items supplied at construction
	Available      int  // items ready to be acquired
	OrdinaryLeases int  // outstanding Acquire leases
	TTLLeases      int  // active AcquireWithTTL leases
	Reclaiming     int  // items inside reclaimer callbacks, disposals included
	Retired        int  // slots permanently removed by the reclaimer
	Waiting        int  // acquirers blocked waiting for an item
	Closed         bool // whether Close has been called
}

// Stats returns a consistent snapshot of the pool's occupancy counters,
// taken under the pool lock. It is intended for metrics, debugging, and
// capacity monitoring; under concurrency the snapshot is stale as soon as it
// is returned.
func (p *Pool[T]) Stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()

	return Stats{
		Capacity:       p.capacity,
		Available:      len(p.items),
		OrdinaryLeases: p.ordinary,
		TTLLeases:      len(p.leases),
		Reclaiming:     p.reclaiming,
		Retired:        p.retired,
		Waiting:        p.waiting,
		Closed:         p.closed,
	}
}

// takeItemLocked removes and returns the oldest available item. It must only
// be called with p.mu held and len(p.items) > 0.
func (p *Pool[T]) takeItemLocked() T {
	item := p.items[0]

	var zero T

	p.items[0] = zero // do not retain the value through the backing array
	p.items = p.items[1:]

	return item
}

// returnItemLocked hands item to the oldest queued waiter, or makes it
// available if no waiter is queued. It must be called with p.mu held on an
// open pool.
func (p *Pool[T]) returnItemLocked(item T) {
	if w := p.dequeueWaiterLocked(); w != nil {
		w.state = waiterDelivered

		if w.withTTL {
			w.lease = p.newLeaseLocked(item, w.ttl)
		} else {
			w.item = item
			p.ordinary++
		}

		close(w.ready)

		return
	}

	p.items = append(p.items, item)
}

func (p *Pool[T]) enqueueWaiterLocked(w *waiter[T]) {
	w.prev = p.tail

	if p.tail != nil {
		p.tail.next = w
	} else {
		p.head = w
	}

	p.tail = w
	p.waiting++
}

func (p *Pool[T]) dequeueWaiterLocked() *waiter[T] {
	w := p.head

	if w == nil {
		return nil
	}

	p.waiting--
	p.head = w.next

	if p.head != nil {
		p.head.prev = nil
	} else {
		p.tail = nil
	}

	w.prev, w.next = nil, nil

	return w
}

// removeWaiterLocked unlinks a waiter that is still queued (cancellation
// path). The caller must have verified w.state == waiterQueued under p.mu.
func (p *Pool[T]) removeWaiterLocked(w *waiter[T]) {
	if w.prev != nil {
		w.prev.next = w.next
	} else {
		p.head = w.next
	}

	if w.next != nil {
		w.next.prev = w.prev
	} else {
		p.tail = w.prev
	}

	w.prev, w.next = nil, nil
	p.waiting--
}
