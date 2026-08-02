package pool

import (
	"context"
	"errors"
	"math/rand"
	"runtime"
	"sync"
	"testing"
	"time"
)

// fakeTimer and fakeClock make expiration deterministic: tests fire timers
// explicitly instead of sleeping. fire mirrors the runtime's behavior for
// time.AfterFunc — the callback runs outside any fake-clock lock — so the
// pool's lock ordering is exercised exactly as in production.

type fakeTimerState int

const (
	timerArmed fakeTimerState = iota
	timerStopped
	timerFired
)

type fakeTimer struct {
	d time.Duration
	f func()

	mu    sync.Mutex
	state fakeTimerState
}

func (ft *fakeTimer) Stop() bool {
	ft.mu.Lock()
	defer ft.mu.Unlock()

	if ft.state != timerArmed {
		return false
	}

	ft.state = timerStopped

	return true
}

// fire invokes the callback if the timer is still armed, and reports whether
// the callback ran.
func (ft *fakeTimer) fire() bool {
	ft.mu.Lock()

	if ft.state != timerArmed {
		ft.mu.Unlock()
		return false
	}

	ft.state = timerFired
	ft.mu.Unlock()

	ft.f()

	return true
}

type fakeClock struct {
	mu     sync.Mutex
	timers []*fakeTimer
}

func (c *fakeClock) factory(d time.Duration, f func()) leaseTimer {
	c.mu.Lock()
	defer c.mu.Unlock()

	ft := &fakeTimer{d: d, f: f}
	c.timers = append(c.timers, ft)

	return ft
}

func (c *fakeClock) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return len(c.timers)
}

func (c *fakeClock) timer(i int) *fakeTimer {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.timers[i]
}

func newTTLPool[T any](items []T) (*Pool[T], *fakeClock) {
	p := New(items)
	c := &fakeClock{}
	p.newTimer = c.factory

	return p, c
}

func requireDoneClosed[T any](t *testing.T, l *Lease[T]) {
	t.Helper()

	select {
	case <-l.Done():
	default:
		t.Fatal("lease Done channel is not closed")
	}
}

func requireDoneOpen[T any](t *testing.T, l *Lease[T]) {
	t.Helper()

	select {
	case <-l.Done():
		t.Fatal("lease Done channel closed unexpectedly")
	default:
	}
}

func TestAcquireWithTTLInvalid(t *testing.T) {
	p, clock := newTTLPool([]int{1})

	for _, ttl := range []time.Duration{0, -time.Second} {
		l, err := p.AcquireWithTTL(context.Background(), ttl)
		if l != nil || !errors.Is(err, ErrInvalidTTL) {
			t.Fatalf("AcquireWithTTL(%v) = %v, %v; want nil, ErrInvalidTTL", ttl, l, err)
		}
	}

	if clock.count() != 0 {
		t.Fatal("invalid TTL created a timer")
	}

	if got := availableLen(p); got != 1 {
		t.Fatalf("available = %d, want 1 (invalid TTL consumed an item)", got)
	}
}

func TestLeaseIDsUniqueAndNonZero(t *testing.T) {
	p, _ := newTTLPool([]int{1, 2, 3})
	seen := map[LeaseID]bool{}
	var leases []*Lease[int]

	for i := 0; i < 3; i++ {
		l, err := p.AcquireWithTTL(context.Background(), time.Hour)
		if err != nil {
			t.Fatal(err)
		}

		if l.ID() == 0 {
			t.Fatal("zero LeaseID issued")
		}

		if seen[l.ID()] {
			t.Fatalf("LeaseID %d issued twice", l.ID())
		}

		seen[l.ID()] = true
		leases = append(leases, l)
	}

	for _, l := range leases {
		if !l.Release() {
			t.Fatalf("Release of active lease %d = false", l.ID())
		}
	}

	l, err := p.AcquireWithTTL(context.Background(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	if seen[l.ID()] {
		t.Fatalf("LeaseID %d reused across generations", l.ID())
	}
}

func TestLeaseReleaseBeforeExpiry(t *testing.T) {
	p, clock := newTTLPool([]string{"v"})

	l, err := p.AcquireWithTTL(context.Background(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	if l.Value() != "v" {
		t.Fatalf("Value = %q, want %q", l.Value(), "v")
	}

	if !l.Release() {
		t.Fatal("first Release = false, want true")
	}

	requireDoneClosed(t, l)
	if l.Release() {
		t.Fatal("second Release = true, want false")
	}

	if clock.timer(0).fire() {
		t.Fatal("timer fired after Release stopped it")
	}

	if got := availableLen(p); got != 1 {
		t.Fatalf("available = %d, want 1", got)
	}

	got, err := p.Acquire(context.Background())
	if err != nil || got != "v" {
		t.Fatalf("re-Acquire = %v, %v; want %q, nil", got, err, "v")
	}
}

func TestLeaseExpiryReclaims(t *testing.T) {
	p, clock := newTTLPool([]string{"v"})

	l, err := p.AcquireWithTTL(context.Background(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	requireDoneOpen(t, l)

	if !clock.timer(0).fire() {
		t.Fatal("armed timer did not fire")
	}

	requireDoneClosed(t, l)
	if l.Release() {
		t.Fatal("Release after expiry = true, want false")
	}

	got, err := p.Acquire(context.Background())
	if err != nil || got != "v" {
		t.Fatalf("Acquire of reclaimed item = %v, %v; want %q, nil", got, err, "v")
	}
}

func TestExpiryHandsToQueuedWaiter(t *testing.T) {
	p, clock := newTTLPool([]int{5})

	if _, err := p.AcquireWithTTL(context.Background(), time.Minute); err != nil {
		t.Fatal(err)
	}

	got := make(chan int, 1)
	go func() {
		v, err := p.Acquire(context.Background())
		if err != nil {
			t.Errorf("waiter: %v", err)
			return
		}
		got <- v
	}()

	waitForWaiters(t, p, 1)

	clock.timer(0).fire()
	if v := recv(t, got); v != 5 {
		t.Fatalf("waiter received %v; want 5", v)
	}

	if got := availableLen(p); got != 0 {
		t.Fatalf("available = %d, want 0 (expiry must hand off directly)", got)
	}
}

func TestTTLWaiterTimerStartsOnDelivery(t *testing.T) {
	p, clock := newTTLPool([]int{9})
	held, _ := p.Acquire(context.Background())

	leasec := make(chan *Lease[int], 1)
	go func() {
		l, err := p.AcquireWithTTL(context.Background(), 42*time.Minute)
		if err != nil {
			t.Errorf("AcquireWithTTL: %v", err)
			return
		}
		leasec <- l
	}()

	waitForWaiters(t, p, 1)
	if clock.count() != 0 {
		t.Fatal("timer created before the acquisition committed")
	}

	p.Release(held)
	l := recv(t, leasec)
	if clock.count() != 1 {
		t.Fatalf("timers = %d, want 1", clock.count())
	}

	if d := clock.timer(0).d; d != 42*time.Minute {
		t.Fatalf("timer duration = %v, want 42m", d)
	}

	clock.timer(0).fire()
	requireDoneClosed(t, l)
	if l.Release() {
		t.Fatal("Release after expiry = true, want false")
	}

	if got := availableLen(p); got != 1 {
		t.Fatalf("available = %d, want 1", got)
	}
}

func TestReleaseExpiryRaceExactlyOnce(t *testing.T) {
	for i := 0; i < 300; i++ {
		p, clock := newTTLPool([]int{i})

		l, err := p.AcquireWithTTL(context.Background(), time.Minute)
		if err != nil {
			t.Fatal(err)
		}

		tm := clock.timer(0)

		var released, fired bool
		var wg sync.WaitGroup
		wg.Add(2)

		go func() { defer wg.Done(); released = l.Release() }()
		go func() { defer wg.Done(); fired = tm.fire() }()

		wg.Wait()

		if !released && !fired {
			t.Fatalf("iteration %d: neither release nor expiry took effect", i)
		}

		if got := availableLen(p); got != 1 {
			t.Fatalf("iteration %d: available = %d, want 1 (item lost or duplicated)", i, got)
		}

		requireDoneClosed(t, l)

		if l.Release() {
			t.Fatalf("iteration %d: late Release = true", i)
		}
	}
}

func TestStaleLeaseCannotAffectNextGeneration(t *testing.T) {
	p, clock := newTTLPool([]int{1})

	l1, err := p.AcquireWithTTL(context.Background(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	clock.timer(0).fire() // expire the first generation

	l2, err := p.AcquireWithTTL(context.Background(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	if l1.ID() == l2.ID() {
		t.Fatal("LeaseID reused across generations")
	}

	if l1.Release() {
		t.Fatal("stale lease Release = true")
	}

	requireDoneOpen(t, l2)
	if got := availableLen(p); got != 0 {
		t.Fatalf("available = %d, want 0 (stale release duplicated the item)", got)
	}

	if !l2.Release() {
		t.Fatal("current lease Release = false")
	}
}

// TestDoneClosesBeforeHandoff verifies the termination-signal ordering: when
// a lease's item is handed to a queued waiter (by expiry or by release), the
// waiter must never be able to observe the item while the previous lease's
// Done channel still reads as active. This is deterministic: close(done)
// precedes close(ready) in the same critical section, and the channel close
// happens-before the waiter's wake-up.
func TestDoneClosesBeforeHandoff(t *testing.T) {
	run := func(t *testing.T, terminate func(l *Lease[int], clock *fakeClock)) {
		p, clock := newTTLPool([]int{1})

		l, err := p.AcquireWithTTL(context.Background(), time.Minute)
		if err != nil {
			t.Fatal(err)
		}

		errc := make(chan error, 1)
		go func() {
			_, err := p.Acquire(context.Background())
			if err != nil {
				errc <- err
				return
			}

			// The instant the handoff wakes us, the previous lease must
			// already be terminated.
			select {
			case <-l.Done():
				errc <- nil
			default:
				errc <- errors.New("item observed while previous lease Done still open")
			}
		}()

		waitForWaiters(t, p, 1)

		terminate(l, clock)
		if err := recv(t, errc); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("expiry", func(t *testing.T) {
		run(t, func(_ *Lease[int], clock *fakeClock) { clock.timer(0).fire() })
	})
	t.Run("release", func(t *testing.T) {
		run(t, func(l *Lease[int], _ *fakeClock) {
			if !l.Release() {
				t.Error("Release of active lease = false")
			}
		})
	})
}

func TestTTLCancelWhileWaitingCreatesNoTimer(t *testing.T) {
	p, clock := newTTLPool[int](nil)

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)

	go func() {
		_, err := p.AcquireWithTTL(ctx, time.Minute)
		errc <- err
	}()

	waitForWaiters(t, p, 1)

	cancel()
	if err := recv(t, errc); !errors.Is(err, context.Canceled) {
		t.Fatalf("AcquireWithTTL = %v; want Canceled", err)
	}

	if clock.count() != 0 {
		t.Fatal("failed TTL acquisition created a timer")
	}
}

func TestCloseInvalidatesLeases(t *testing.T) {
	p, clock := newTTLPool([]int{1})

	l, err := p.AcquireWithTTL(context.Background(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	p.Close()
	requireDoneClosed(t, l)

	if l.Release() {
		t.Fatal("Release after Close = true, want false")
	}

	if clock.timer(0).fire() {
		t.Fatal("Close left the lease timer armed")
	}
}

func TestExpiryCallbackAfterCloseIsHarmless(t *testing.T) {
	p, clock := newTTLPool([]int{1})

	l, err := p.AcquireWithTTL(context.Background(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	id := l.ID()
	_ = clock

	p.Close()
	// Simulate a timer callback that had already started before Close could
	// stop it: it must find the pool closed and reintroduce nothing.
	p.expire(id, 0)

	if _, err := p.Acquire(context.Background()); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("Acquire = %v; want ErrPoolClosed", err)
	}

	p.mu.Lock()
	items, leases := len(p.items), len(p.leases)
	p.mu.Unlock()

	if items != 0 || leases != 0 {
		t.Fatalf("post-close expiry left items=%d leases=%d; want 0, 0", items, leases)
	}
}

func TestRealTimerExpiry(t *testing.T) {
	p := New([]string{"s"})
	l, err := p.AcquireWithTTL(context.Background(), 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}

	select {
	case <-l.Done():
	case <-time.After(testTimeout):
		t.Fatal("lease did not expire with the real timer")
	}

	if l.Release() {
		t.Fatal("Release after expiry = true, want false")
	}

	got, err := p.Acquire(context.Background())
	if err != nil || got != "s" {
		t.Fatalf("Acquire of reclaimed item = %v, %v; want %q, nil", got, err, "s")
	}
}

func TestCloseUnblocksTTLWaiterWithoutTimer(t *testing.T) {
	p, clock := newTTLPool[int](nil)
	errc := make(chan error, 1)

	go func() {
		_, err := p.AcquireWithTTL(context.Background(), time.Minute)
		errc <- err
	}()

	waitForWaiters(t, p, 1)

	p.Close()

	if err := recv(t, errc); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("queued TTL waiter after Close = %v; want ErrPoolClosed", err)
	}

	if clock.count() != 0 {
		t.Fatal("closed-out TTL waiter created a timer")
	}
}

func TestRenewExtendsLease(t *testing.T) {
	p, clock := newTTLPool([]int{1})

	l, err := p.AcquireWithTTL(context.Background(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	if !l.Renew(2 * time.Minute) {
		t.Fatal("Renew of active lease = false")
	}

	if clock.count() != 2 {
		t.Fatalf("timers = %d, want 2 (renewal must arm a fresh timer)", clock.count())
	}

	if d := clock.timer(1).d; d != 2*time.Minute {
		t.Fatalf("renewed timer duration = %v, want 2m", d)
	}

	if clock.timer(0).fire() {
		t.Fatal("original timer fired after Renew stopped it")
	}

	requireDoneOpen(t, l)

	clock.timer(1).fire()
	requireDoneClosed(t, l)

	if got := availableLen(p); got != 1 {
		t.Fatalf("available = %d, want 1", got)
	}
}

// TestRenewNeutralizesStaleCallback covers the race Renew cannot prevent by
// stopping the timer: the pre-renewal callback has already fired and is
// blocked on the pool mutex when the renewal commits. The lease stays
// registered across a renewal, so only the arming generation distinguishes
// the stale callback from the live one — it must not expire the renewed
// lease.
func TestRenewNeutralizesStaleCallback(t *testing.T) {
	p, _ := newTTLPool([]int{1})

	l, err := p.AcquireWithTTL(context.Background(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	if !l.Renew(time.Minute) {
		t.Fatal("Renew of active lease = false")
	}

	// Deliver the generation-0 callback by hand, as if it had fired just
	// before the renewal and lost the lock race.
	p.expire(l.ID(), 0)

	requireDoneOpen(t, l)
	if got := availableLen(p); got != 0 {
		t.Fatalf("available = %d, want 0 (stale callback reclaimed a renewed lease)", got)
	}

	// The current generation still expires normally.
	p.expire(l.ID(), 1)
	requireDoneClosed(t, l)

	if got := availableLen(p); got != 1 {
		t.Fatalf("available = %d, want 1", got)
	}
}

// TestRenewOnCopiedLease guards the canonical-entry rule: renewing through a
// copied handle must renew the registered lease itself. If Renew mutated only
// the receiver, the replacement timer would carry a generation the canonical
// entry never reaches — expiration would be silently disabled and the slot
// leaked until an explicit release.
func TestRenewOnCopiedLease(t *testing.T) {
	p, clock := newTTLPool([]int{1})

	l, err := p.AcquireWithTTL(context.Background(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	cp := *l
	if !cp.Renew(2 * time.Minute) {
		t.Fatal("Renew via copy = false")
	}

	if clock.count() != 2 {
		t.Fatalf("timers = %d, want 2 (copy renewal must arm a fresh timer)", clock.count())
	}

	if clock.timer(0).fire() {
		t.Fatal("original timer fired after copy renewal stopped it")
	}

	// The replacement timer must expire the canonical lease.
	if !clock.timer(1).fire() {
		t.Fatal("replacement timer was not armed")
	}

	requireDoneClosed(t, l)

	if got := availableLen(p); got != 1 {
		t.Fatalf("available = %d, want 1 (copy renewal leaked the slot)", got)
	}

	if l.Release() || cp.Release() {
		t.Fatal("Release after expiry = true")
	}
}

// TestReleaseOnStaleCopy: a copy taken before a renewal holds the superseded
// timer; releasing through it must stop the lease's current timer via the
// canonical entry, not the copy's stale one.
func TestReleaseOnStaleCopy(t *testing.T) {
	p, clock := newTTLPool([]int{1})

	l, err := p.AcquireWithTTL(context.Background(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	cp := *l // becomes stale at the renewal below
	if !l.Renew(time.Minute) {
		t.Fatal("Renew = false")
	}

	if !cp.Release() {
		t.Fatal("Release via stale copy = false")
	}

	requireDoneClosed(t, l)

	if clock.timer(1).fire() {
		t.Fatal("release via stale copy left the current timer armed")
	}

	if got := availableLen(p); got != 1 {
		t.Fatalf("available = %d, want 1", got)
	}
}

func TestRenewAfterTerminalReturnsFalse(t *testing.T) {
	t.Run("release", func(t *testing.T) {
		p, _ := newTTLPool([]int{1})
		l, err := p.AcquireWithTTL(context.Background(), time.Minute)
		if err != nil {
			t.Fatal(err)
		}

		l.Release()
		if l.Renew(time.Minute) {
			t.Fatal("Renew after Release = true")
		}

		if got := availableLen(p); got != 1 {
			t.Fatalf("available = %d, want 1 (failed Renew changed pool state)", got)
		}
	})

	t.Run("expiry", func(t *testing.T) {
		p, clock := newTTLPool([]int{1})
		l, err := p.AcquireWithTTL(context.Background(), time.Minute)
		if err != nil {
			t.Fatal(err)
		}

		clock.timer(0).fire()
		if l.Renew(time.Minute) {
			t.Fatal("Renew after expiry = true (renewal resurrected a lease)")
		}

		if got := availableLen(p); got != 1 {
			t.Fatalf("available = %d, want 1 (failed Renew changed pool state)", got)
		}
	})

	t.Run("close", func(t *testing.T) {
		p, _ := newTTLPool([]int{1})
		l, err := p.AcquireWithTTL(context.Background(), time.Minute)
		if err != nil {
			t.Fatal(err)
		}

		p.Close()
		if l.Renew(time.Minute) {
			t.Fatal("Renew after Close = true")
		}
	})
}

func TestRenewInvalidTTLPanics(t *testing.T) {
	p, _ := newTTLPool([]int{1})

	l, err := p.AcquireWithTTL(context.Background(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	defer func() {
		if recover() == nil {
			t.Fatal("Renew(0) did not panic")
		}
	}()

	l.Renew(0)
}

func TestRenewExpiryRace(t *testing.T) {
	for i := 0; i < 300; i++ {
		p, clock := newTTLPool([]int{1})

		l, err := p.AcquireWithTTL(context.Background(), time.Minute)
		if err != nil {
			t.Fatal(err)
		}

		tm := clock.timer(0)

		var renewed bool
		var wg sync.WaitGroup
		wg.Add(2)

		go func() { defer wg.Done(); renewed = l.Renew(time.Minute) }()
		go func() { defer wg.Done(); tm.fire() }()

		wg.Wait()

		if renewed {
			// The renewal won; the lease must be alive even if the stale
			// callback ran afterwards.
			requireDoneOpen(t, l)

			if got := availableLen(p); got != 0 {
				t.Fatalf("iteration %d: available = %d, want 0", i, got)
			}

			if !l.Release() {
				t.Fatalf("iteration %d: Release of renewed lease = false", i)
			}
		} else {
			// Expiry committed before the renewal could take the lock.
			requireDoneClosed(t, l)

			if got := availableLen(p); got != 1 {
				t.Fatalf("iteration %d: available = %d, want 1", i, got)
			}
		}
	}
}

// checkAccounting asserts the conservation invariant of §18: while the pool
// is open, available items plus active ordinary leases plus active TTL
// leases plus in-flight reclamations plus retired slots equals capacity, at
// any point where the pool mutex is quiescent.
func checkAccounting[T any](t *testing.T, p *Pool[T], capN int) {
	t.Helper()
	p.mu.Lock()

	items, ordinary, leases := len(p.items), p.ordinary, len(p.leases)
	reclaiming, retired, closed := p.reclaiming, p.retired, p.closed
	p.mu.Unlock()

	if closed {
		return
	}

	if items+ordinary+leases+reclaiming+retired != capN {
		t.Errorf("accounting broken: items=%d ordinary=%d ttl=%d reclaiming=%d retired=%d, want total %d",
			items, ordinary, leases, reclaiming, retired, capN)
	}
}

func TestMixedStressAccounting(t *testing.T) {
	const capN = 3
	p := New([]int{0, 1, 2})

	var wg sync.WaitGroup

	for g := 0; g < 6; g++ {
		wg.Add(1)

		go func(seed int64) {
			defer wg.Done()

			rng := rand.New(rand.NewSource(seed))

			for i := 0; i < 60; i++ {
				switch rng.Intn(5) {
				case 0: // ordinary acquire and release
					v, err := p.Acquire(context.Background())
					if err != nil {
						t.Errorf("Acquire: %v", err)
						return
					}

					runtime.Gosched()
					p.Release(v)
				case 1: // TTL lease released promptly (may lose to expiry)
					l, err := p.AcquireWithTTL(context.Background(), time.Duration(1+rng.Intn(2))*time.Millisecond)
					if err != nil {
						t.Errorf("AcquireWithTTL: %v", err)
						return
					}

					runtime.Gosched()
					l.Release() // false when expiry won the race; both are valid
				case 2: // TTL lease abandoned; the item must return via expiry
					if _, err := p.AcquireWithTTL(context.Background(), time.Millisecond); err != nil {
						t.Errorf("AcquireWithTTL: %v", err)
						return
					}
				case 3: // acquisition attempt under a tight deadline
					ctx, cancel := context.WithTimeout(context.Background(), 500*time.Microsecond)
					v, err := p.Acquire(ctx)
					cancel()

					if err == nil {
						p.Release(v)
					}
				case 4: // TTL lease kept alive by renewal, then released
					l, err := p.AcquireWithTTL(context.Background(), time.Millisecond)
					if err != nil {
						t.Errorf("AcquireWithTTL: %v", err)
						return
					}

					for r := 0; r < 3; r++ {
						if !l.Renew(time.Millisecond) {
							break // expired first; reclamation returned the item
						}
						runtime.Gosched()
					}

					l.Release() // false if expiry beat the last renewal window
				}

				if i%10 == 0 {
					checkAccounting(t, p, capN)
				}
			}
		}(int64(g))
	}

	wg.Wait()

	// Abandoned leases come back through their real expiry timers; wait for
	// the books to balance before the final assertions.
	deadline := time.Now().Add(testTimeout)
	for {
		p.mu.Lock()
		balanced := len(p.items) == capN && p.ordinary == 0 && len(p.leases) == 0
		p.mu.Unlock()

		if balanced {
			break
		}

		if time.Now().After(deadline) {
			t.Fatal("pool did not drain back to fully available")
		}

		time.Sleep(time.Millisecond)
	}

	p.Close()

	if _, err := p.Acquire(context.Background()); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("Acquire after Close = %v; want ErrPoolClosed", err)
	}
}

func TestPoolReleaseOfTTLValuePanics(t *testing.T) {
	p, _ := newTTLPool([]int{1})

	l, err := p.AcquireWithTTL(context.Background(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	defer func() {
		if recover() == nil {
			t.Fatal("Pool.Release of a TTL value did not panic")
		}
	}()

	p.Release(l.Value())
}
