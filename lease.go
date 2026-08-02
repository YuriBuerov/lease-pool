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
// not meaningful and must not be used. Copies of a valid handle share the
// lease's identity: every method resolves the lease's canonical state
// through the pool, so a copy behaves exactly like the original.
type Lease[T any] struct {
	pool  *Pool[T]
	id    LeaseID
	value T

	// done is closed exactly once, on the lease's terminal transition.
	done chan struct{}

	// timer is set under pool.mu before the lease is returned to any caller
	// and read only under pool.mu afterwards. timerGen counts timer armings:
	// Renew bumps it and re-arms, and an expiry callback armed under an older
	// generation is ignored. Guarded by pool.mu.
	//
	// Both fields are meaningful only on the canonical entry in Pool.leases.
	// Methods must look that entry up and mutate it — never the receiver,
	// which may be a caller's copy of the handle.
	timer    leaseTimer
	timerGen uint64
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

// Renew extends an active lease with a fresh, full TTL window measured from
// the moment the renewal commits; the previous deadline is discarded. It
// returns true only if the lease was still active. Once any terminal
// transition has committed — release, expiry, or pool Close — Renew returns
// false and changes nothing; renewal cannot resurrect a lease. Renewing
// never changes the lease's ID or Done channel.
//
// A non-positive ttl is a programmer error and panics (the counterpart of
// ErrInvalidTTL on AcquireWithTTL; Renew's boolean result is reserved for
// the legitimate lost-the-race-to-expiry outcome).
//
// Renew is safe for concurrent use. When several calls race, each returns
// true while the lease is active and the latest committed window wins.
func (l *Lease[T]) Renew(ttl time.Duration) bool {
	if ttl <= 0 {
		panic("pool: Renew TTL must be positive")
	}

	p := l.pool
	p.mu.Lock()

	// Mutate the canonical registry entry, never the receiver: the caller
	// may hold a copy of the handle, and a generation bumped only on a copy
	// would leave the registered lease behind — its replacement timer's
	// callback would be ignored and the lease would never expire.
	canon, active := p.leases[l.id]
	if !active {
		p.mu.Unlock()
		return false
	}

	// Stopping the old timer is best effort: its callback may already have
	// fired and be blocked on p.mu. Bumping the arming generation is what
	// actually neutralizes it — the lease stays registered across a renewal,
	// so the registry check alone cannot.
	canon.timer.Stop()
	canon.timerGen++
	p.armTimerLocked(canon, ttl)

	p.mu.Unlock()

	return true
}

// Release returns the item to the pool if this lease is still active. It
// returns true only for the call that transitions the lease from active to
// released; late (post-expiry, post-Close) and repeated calls return false
// and change no pool state.
func (l *Lease[T]) Release() bool {
	p := l.pool
	p.mu.Lock()

	canon, active := p.leases[l.id]
	if !active {
		p.mu.Unlock()
		return false
	}

	delete(p.leases, l.id)
	// The canonical entry, not the receiver, holds the current timer: the
	// receiver may be a copy taken before a renewal replaced it.
	canon.timer.Stop()

	// Close done before the handoff: returnItemLocked can wake the next
	// holder, whose fast path does not take p.mu, so the next holder must
	// never be able to observe the item while this lease's Done still reads
	// as active.
	close(canon.done)

	p.reclaimLocked(canon.value, ReclaimReleased)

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
	p.armTimerLocked(l, ttl)

	return l
}

// armTimerLocked starts (or, on renewal, replaces) l's expiry timer for a
// fresh ttl window. The callback captures only the pool, the lease ID, and
// the current arming generation — never l itself, which would keep the lease
// and its value reachable through the timer after termination. Must be
// called with p.mu held while l is registered.
func (p *Pool[T]) armTimerLocked(l *Lease[T], ttl time.Duration) {
	id, gen := l.id, l.timerGen
	l.timer = p.startTimerLocked(ttl, func() { p.expire(id, gen) })
}

// expire is the TTL timer callback for one arming of one lease. The
// mutex-protected lease state, not the timer, is the correctness mechanism:
// the callback is a no-op if the lease already terminated (released or pool
// closed) or was renewed since this timer was armed (generation mismatch).
// Otherwise it terminates the lease: closes Done, then hands the item to the
// oldest queued waiter or requeues it. It never blocks on a channel send and
// terminates promptly.
func (p *Pool[T]) expire(id LeaseID, gen uint64) {
	p.mu.Lock()

	l, active := p.leases[id]
	if !active || l.timerGen != gen {
		p.mu.Unlock()
		return
	}

	delete(p.leases, id)

	// Done must close before the handoff can wake the next holder; see the
	// matching comment in Lease.Release.
	close(l.done)
	p.reclaimLocked(l.value, ReclaimExpired)

	p.mu.Unlock()
}

// leaseTimer is the minimal timer surface the pool needs. time.Timer
// satisfies it in production; tests substitute a deterministic fake.
type leaseTimer interface {
	// Stop attempts to prevent the callback from firing. Best effort: a
	// callback that has already started is instead neutralized by the lease
	// registry and arming-generation checks in expire. Stop must not block.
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
