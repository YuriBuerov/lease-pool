package pool

import "time"

// LeaseID identifies one TTL acquisition. IDs are non-zero, unique for the
// lifetime of the pool, and never reused, so a LeaseID can double as a
// fencing token: downstream operations may record the ID under which they
// were started and reject work from a lease generation that is no longer
// active.
type LeaseID uint64

// Lease is the handle for one AcquireWithTTL acquisition. It carries the
// identity that Pool.Release lacks: releasing through the handle lets the
// pool tell a live lease from a stale one, so a late release after expiry
// can be rejected instead of duplicating the item.
//
// A lease is active until exactly one terminal transition: Release, TTL
// expiry, or pool Close. Whichever commits first under the pool mutex wins;
// the others become no-ops.
//
// Leases are created only by Pool.AcquireWithTTL. The zero value of Lease is
// not meaningful and must not be used.
type Lease[T any] struct {
	pool  *Pool[T]
	id    LeaseID
	value T

	// done is closed exactly once, on the lease's terminal transition.
	done chan struct{}

	// timer is set under pool.mu before the lease is returned to any caller
	// and read only under pool.mu afterwards.
	timer leaseTimer
}

// ID returns the unique ID of this acquisition.
func (l *Lease[T]) ID() LeaseID { return l.id }

// Value returns the leased value. It remains callable after the lease
// terminates and does not imply that the lease is still valid; check Done
// or the result of Release for validity.
func (l *Lease[T]) Value() T { return l.value }

// Done returns a channel that is closed when the lease is released, expires,
// or is invalidated by Close. Holders that may outlive the TTL should watch
// it and stop using the value promptly once it closes.
//
// Done is always closed before the reclaimed item can be observed by any
// subsequent acquirer. This cannot make a stale holder stop, but it
// guarantees the termination signal is never behind the reassignment.
func (l *Lease[T]) Done() <-chan struct{} { return l.done }

// Release returns the item to the pool if this lease is still active. It
// returns true only for the call that transitions the lease from active to
// released; late (post-expiry, post-Close) and repeated calls return false
// and change no pool state.
func (l *Lease[T]) Release() bool {
	p := l.pool
	p.mu.Lock()

	if _, active := p.leases[l.id]; !active {
		p.mu.Unlock()
		return false
	}

	delete(p.leases, l.id)
	l.timer.Stop()

	// Close done before the handoff: returnItemLocked can wake the next
	// holder, whose fast path does not take p.mu, so the next holder must
	// never be able to observe the item while this lease's Done still reads
	// as active.
	close(l.done)

	p.returnItemLocked(l.value)

	p.mu.Unlock()

	return true
}

// newLeaseLocked commits a TTL acquisition: it registers a new active lease
// for item and starts its expiry timer. The TTL therefore begins when the
// assignment commits, immediately before the acquisition becomes observable
// to the caller. Must be called with p.mu held on an open pool.
func (p *Pool[T]) newLeaseLocked(item T, ttl time.Duration) *Lease[T] {
	p.nextID++

	l := &Lease[T]{
		pool:  p,
		id:    p.nextID,
		value: item,
		done:  make(chan struct{}),
	}

	if p.leases == nil {
		p.leases = make(map[LeaseID]*Lease[T])
	}

	p.leases[l.id] = l

	// Capture only the pool and the ID: closing over l would keep the lease
	// (and the leased value) reachable through the timer even after release.
	id := l.id
	l.timer = p.startTimerLocked(ttl, func() { p.expire(id) })

	return l
}

// expire is the TTL timer callback. It deliberately captures only the pool
// and the lease ID; the mutex-protected lease registry, not the timer, is
// the correctness mechanism. If the lease already terminated (released or
// pool closed), the callback is a no-op. Otherwise it terminates the lease:
// closes Done, then hands the item to the oldest queued waiter or requeues
// it. It never blocks on a channel send and terminates promptly.
func (p *Pool[T]) expire(id LeaseID) {
	p.mu.Lock()

	l, active := p.leases[id]
	if !active {
		p.mu.Unlock()
		return
	}

	delete(p.leases, id)

	// Done must close before the handoff can wake the next holder; see the
	// matching comment in Lease.Release.
	close(l.done)
	p.returnItemLocked(l.value)

	p.mu.Unlock()
}

// leaseTimer is the minimal timer surface the pool needs. time.Timer
// satisfies it in production; tests substitute a deterministic fake.
type leaseTimer interface {
	// Stop attempts to prevent the callback from firing. Best effort: a
	// callback that has already started is instead neutralized by the lease
	// registry check in expire. Stop must not block.
	Stop() bool
}

// timerFactory creates a one-shot timer that invokes f from its own
// goroutine after d. It is called with the pool mutex held, so
// implementations must not block and must not run f synchronously.
type timerFactory func(d time.Duration, f func()) leaseTimer

func (p *Pool[T]) startTimerLocked(d time.Duration, f func()) leaseTimer {
	if p.newTimer != nil {
		return p.newTimer(d, f)
	}

	return time.AfterFunc(d, f)
}
