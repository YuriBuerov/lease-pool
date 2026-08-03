// Package pool provides a fixed-capacity, generic, concurrency-safe pool of
// reusable items with blocking acquisition, context cancellation, explicit
// closure, and optional expiring (TTL) leases.
//
// A pool is created pre-filled and its capacity never changes:
//
//	p := pool.New([]*Conn{c1, c2, c3})
//
//	conn, err := p.Acquire(ctx)
//	if err != nil { ... }
//	defer p.Release(conn)
//
// Acquire blocks — without polling and without spawning goroutines — until an
// item is free, the context ends, or the pool is closed, whichever commits
// first. Blocked acquirers are served in FIFO order, and a released item is
// handed directly to the oldest waiter, so new callers cannot barge past
// queued ones. Close wakes every waiter with ErrPoolClosed and permanently
// closes the pool; it does not revoke items already handed out and never
// calls methods on the pooled values.
//
// # Ordinary releases are unchecked
//
// Pool.Release carries no acquisition identity, so it is valid only under a
// strict caller contract: release exactly the items obtained from a
// successful Acquire on the same pool, exactly once each, and never a value
// obtained from AcquireWithTTL. For an arbitrary T (possibly non-comparable,
// possibly containing duplicates) the pool cannot verify this in general;
// a foreign or duplicate release can silently break the capacity guarantee.
// On an open pool, a release when no ordinary lease is outstanding panics
// to surface the bug instead of corrupting the pool. Release after Close is
// always a no-op.
//
// # TTL leases
//
// AcquireWithTTL returns a *Lease rather than a bare value:
//
//	lease, err := p.AcquireWithTTL(ctx, 30*time.Second)
//	if err != nil { ... }
//	defer lease.Release()
//	use(lease.Value())
//
// If the holder does not call Lease.Release within the TTL, the pool
// reclaims the item and makes it available to other acquirers again. The
// lease handle is what makes this safe on the pool's side: each acquisition
// has a unique LeaseID, and exactly one terminal transition — release,
// expiry, or Close — wins under the pool's lock. A late Lease.Release after
// expiry returns false and is ignored, so a stale holder cannot re-inject an
// item that was already reclaimed and handed to someone else.
//
// A holder that needs more time can call Lease.Renew before expiry to start
// a fresh TTL window. Renew returns false once the lease has terminated for
// any reason; it never resurrects a lease, so a keep-alive loop that misses
// its deadline fails safe.
//
// # The stale-holder limitation
//
// What the handle cannot do is revoke the Go value itself. After expiry the
// previous holder still physically has (and may keep using) the value while
// a new lease-holder uses it too. The pool guarantees at most capacity
// active, valid leases — not that expired holders have stopped. Production
// uses that lease real resources (storage volumes, replication slots,
// control-plane objects) must therefore add cooperation or fencing:
//
//   - holders should stop promptly when Lease.Done() closes;
//   - downstream operations should carry the LeaseID (or another monotonic
//     generation) and be rejected by the authoritative resource when the
//     generation is no longer active;
//   - resources that cannot be fenced should be discarded and replaced on
//     expiry rather than requeued.
//
// By default the pool requeues the same value immediately on expiry, which
// is demonstration behavior, not a recommendation for unfenced production
// resources. Configure a reclaimer to change that.
//
// # Reclamation and disposal
//
// NewWithOptions(items, WithReclaimer(fn)) routes every item returning to
// the pool — by release, expiry, or closure — through fn, so resources can
// be reset, reprovisioned, or retired between leases:
//
//	p := pool.NewWithOptions(envs, pool.WithReclaimer(
//		func(e *Env, reason pool.ReclaimReason) (*Env, bool) {
//			if err := e.Reset(); err != nil {
//				return nil, false // retire the broken environment
//			}
//			return e, true
//		}))
//
// For released and expired items fn runs on its own short-lived goroutine
// (at most capacity are in flight), outside the pool lock, and the item
// becomes available to other acquirers only after fn returns it — the
// expired-then-cleaned-then-requeued sequence recommended for real
// resources. Returning false permanently retires the slot, reducing
// effective capacity. Close calls fn synchronously for every item the pool
// still owns, with reason ReclaimClosed, ignoring the result. See
// WithReclaimer for the full contract.
//
// Pool.Stats returns a point-in-time occupancy snapshot (capacity,
// available, leases, waiters, reclamations, retirements) for metrics and
// monitoring.
//
// The zero value of Pool is an empty, open pool. A Pool must not be copied
// after first use.
package pool
