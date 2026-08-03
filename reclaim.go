package pool

// ReclaimReason tells a reclaimer why an item is passing through it.
type ReclaimReason uint8

const (
	// ReclaimReleased means the holder returned the item cooperatively,
	// through Pool.Release or Lease.Release.
	ReclaimReleased ReclaimReason = iota

	// ReclaimExpired means a TTL lease expired without a release; the
	// previous holder may still be using the value (see the stale-holder
	// limitation in the package documentation).
	ReclaimExpired

	// ReclaimClosed means the pool was closed while it owned the item. The
	// callback's return values are ignored: nothing returns to a closed
	// pool.
	ReclaimClosed
)

func (r ReclaimReason) String() string {
	switch r {
	case ReclaimReleased:
		return "released"
	case ReclaimExpired:
		return "expired"
	case ReclaimClosed:
		return "closed"
	default:
		return "unknown"
	}
}

// Option configures a Pool created by NewWithOptions.
type Option[T any] func(*Pool[T])

// NewWithOptions is New with configuration options applied before the pool
// is visible to any other goroutine.
func NewWithOptions[T any](items []T, opts ...Option[T]) *Pool[T] {
	p := New(items)

	for _, opt := range opts {
		opt(p)
	}

	return p
}

// WithReclaimer intercepts every item returning to the pool with fn, so
// resources can be reset, reprovisioned, or retired between leases:
//
//   - On Pool.Release, Lease.Release, and TTL expiry, fn runs on its own
//     goroutine with reason ReclaimReleased or ReclaimExpired. Return
//     (value, true) to make value available again — it is handed to the
//     oldest waiter or requeued only after fn returns — or (_, false) to
//     retire the slot permanently, reducing the pool's effective capacity.
//   - On Close, fn is called synchronously, before Close returns, once for
//     every item the pool still owns (available items and items held by
//     invalidated TTL leases), with reason ReclaimClosed; the return values
//     are ignored. Items held by ordinary acquirers at close never pass
//     through fn.
//
// At most capacity reclamations are in flight at once, each on a short-lived
// goroutine, so fn must be safe for concurrent use. fn runs without the pool
// lock and may block, retry, or build a replacement value, but it must not
// panic — a panic on the expiry path crashes the program — and it must never
// block on the pool's own capacity: a blocking Acquire inside fn can wait on
// the very item fn is reclaiming and deadlock the callback, the slot, and
// the goroutine permanently. If fn must acquire from this pool, use a
// context that can expire and handle failure.
//
// If the pool closes while a released- or expired-path fn is in flight, a
// (value, true) result can no longer be requeued; the pool then invokes fn
// once more with ReclaimClosed so the value it returned can be disposed. A
// retiring (_, false) result is dropped without a further call.
//
// A nil fn leaves the pool's default behavior: items return immediately.
func WithReclaimer[T any](fn func(value T, reason ReclaimReason) (T, bool)) Option[T] {
	return func(p *Pool[T]) { p.reclaimer = fn }
}

// reclaimLocked routes a returning item: through the reclaimer when one is
// configured, otherwise straight back to the pool. Must be called with p.mu
// held on an open pool.
func (p *Pool[T]) reclaimLocked(item T, reason ReclaimReason) {
	if p.reclaimer == nil {
		p.returnItemLocked(item)

		return
	}

	p.reclaiming++

	go p.runReclaim(item, reason)
}

// runReclaim executes the reclaimer outside the lock and commits its result:
// requeue, retire, or — if the pool closed while the callback ran — hand the
// value back to the callback for disposal.
func (p *Pool[T]) runReclaim(item T, reason ReclaimReason) {
	value, ok := p.reclaimer(item, reason) // user code; unlocked, may block

	p.mu.Lock()

	closed := p.closed

	// A disposal below keeps the item counted in Stats.Reclaiming until its
	// callback returns; every other outcome ends the reclamation here.
	if !closed || !ok {
		p.reclaiming--
	}

	switch {
	case closed:
		// Handled below, outside the lock.
	case ok:
		p.returnItemLocked(value)
	default:
		p.retired++
	}

	p.mu.Unlock()

	// A (value, true) result means cleanup succeeded and ownership came back
	// to the pool — but a closed pool cannot accept it. Dispose it exactly
	// as Close disposes every other pool-owned item. A retiring result needs
	// no disposal: the callback already declared that value dead.
	if closed && ok {
		p.reclaimer(value, ReclaimClosed)

		p.mu.Lock()
		p.reclaiming--
		p.mu.Unlock()
	}
}
