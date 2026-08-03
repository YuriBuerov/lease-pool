# lease-pool

A fixed-capacity, generic, concurrency-safe pool of reusable items for Go,
with blocking acquisition, context cancellation, FIFO fairness, explicit
closure, and expiring (TTL) leases.

```go
import pool "github.com/YuriBuerov/lease-pool"
```

Requires Go 1.21+. Standard library only.

## Usage

Ordinary acquisition — the caller owns the item until it releases it:

```go
p := pool.New([]*Conn{c1, c2, c3})
defer p.Close()

conn, err := p.Acquire(ctx)
if err != nil {
    return err
}
defer p.Release(conn)
```

TTL lease — the pool reclaims the item automatically if the holder does not
release within the TTL:

```go
lease, err := p.AcquireWithTTL(ctx, 30*time.Second)
if err != nil {
    return err
}
defer lease.Release() // returns false if the lease already expired

use(lease.Value())
```

Long-running holders can extend an active lease with a fresh TTL window;
`Renew` returns `false` once the lease has terminated and never resurrects
it:

```go
if !lease.Renew(30 * time.Second) {
    return errLeaseLost // expired (or pool closed) before the renewal
}
```

Reclaimer — reset, reprovision, or retire resources between leases; items
return to circulation only after cleanup succeeds:

```go
p := pool.NewWithOptions(envs, pool.WithReclaimer(
    func(e *Env, reason pool.ReclaimReason) (*Env, bool) {
        if err := e.Reset(); err != nil {
            return nil, false // retire the broken environment
        }
        return e, true
    }))
```

The reason is `ReclaimReleased`, `ReclaimExpired`, or `ReclaimClosed`; on
close the callback runs synchronously as a disposer and its result is
ignored.

Observability — `p.Stats()` returns a consistent occupancy snapshot
(capacity, available, leases, waiters, reclamations, retirements) for
metrics and capacity monitoring.

## Guarantees

- At most `len(items)` active, valid leases at any time.
- Blocked acquirers are served FIFO; released items are handed directly to
  the oldest waiter, so newcomers cannot barge.
- No polling, no `time.Sleep`, and no internal goroutines beyond the
  runtime's own timer callbacks (plus, with `WithReclaimer`, one
  short-lived goroutine per in-flight reclamation, bounded by capacity).
- Exactly one terminal transition per TTL lease — release, expiry, or pool
  close — decided under one lock; a late `Lease.Release` after expiry
  returns `false` instead of corrupting capacity.
- A lease's `Done()` channel closes before the reclaimed item can be
  observed by any subsequent acquirer.

## Caveats

- `Pool.Release` carries no acquisition identity: release exactly what you
  acquired, exactly once, and never a TTL value. The provably-invalid case
  (a release with no outstanding ordinary lease) panics.
- Expiry cannot revoke the Go value itself: a stale holder may still use it
  while a new holder owns the lease. Real resources need cooperation
  (watch `Done()`), fencing via `Lease.ID()`, or discard-and-replace.

## Development

```sh
make check   # fmt + vet + test + race + stress; the full gate
```

| Target        | What it runs                            |
| ------------- | --------------------------------------- |
| `make test`   | `go test ./...`                         |
| `make race`   | `go test -race -cpu=1,4 ./...`          |
| `make stress` | `go test -race -count=100 ./...` (~40s) |
| `make vet`    | `go vet ./...`                          |
| `make cover`  | `go test -cover ./...`                  |
| `make fmt`    | fails if `gofmt -l .` finds files       |
