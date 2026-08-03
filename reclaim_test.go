package pool

import (
	"context"
	"errors"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewWithOptionsPlain(t *testing.T) {
	p := NewWithOptions([]int{1, 2})

	got, err := p.Acquire(context.Background())
	if err != nil || got != 1 {
		t.Fatalf("Acquire = %v, %v; want 1, nil", got, err)
	}

	p.Release(got)
}

func TestReclaimReasonString(t *testing.T) {
	cases := map[ReclaimReason]string{
		ReclaimReleased:  "released",
		ReclaimExpired:   "expired",
		ReclaimClosed:    "closed",
		ReclaimReason(9): "unknown",
	}
	for r, want := range cases {
		if got := r.String(); got != want {
			t.Errorf("ReclaimReason(%d).String() = %q, want %q", r, got, want)
		}
	}
}

func TestReclaimerOnOrdinaryRelease(t *testing.T) {
	reasonc := make(chan ReclaimReason, 1)

	p := NewWithOptions([]int{1}, WithReclaimer(func(v int, reason ReclaimReason) (int, bool) {
		reasonc <- reason
		return v + 100, true
	}))

	v, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	p.Release(v)

	if r := recv(t, reasonc); r != ReclaimReleased {
		t.Fatalf("reason = %v, want released", r)
	}

	// Acquire blocks until the reclaimed value is requeued.
	got, err := p.Acquire(context.Background())
	if err != nil || got != 101 {
		t.Fatalf("Acquire after reclaim = %v, %v; want 101, nil", got, err)
	}
}

func TestReclaimerOnLeaseRelease(t *testing.T) {
	reasonc := make(chan ReclaimReason, 1)

	p := NewWithOptions([]string{"env"}, WithReclaimer(func(v string, reason ReclaimReason) (string, bool) {
		reasonc <- reason
		return v, true
	}))

	l, err := p.AcquireWithTTL(context.Background(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	if !l.Release() {
		t.Fatal("Release of active lease = false")
	}

	if r := recv(t, reasonc); r != ReclaimReleased {
		t.Fatalf("reason = %v, want released", r)
	}

	got, err := p.Acquire(context.Background())
	if err != nil || got != "env" {
		t.Fatalf("Acquire after reclaim = %v, %v; want env, nil", got, err)
	}
}

// TestReclaimDelaysAvailability verifies the §12 ordering: an item returns
// to circulation only after cleanup completes.
func TestReclaimDelaysAvailability(t *testing.T) {
	gate := make(chan struct{})

	p := NewWithOptions([]int{1}, WithReclaimer(func(v int, _ ReclaimReason) (int, bool) {
		<-gate
		return v, true
	}))

	v, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	p.Release(v)

	// While cleanup is gated the item must not be acquirable.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	if _, err := p.Acquire(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Acquire during reclamation = %v; want DeadlineExceeded", err)
	}

	close(gate)

	got, err := p.Acquire(context.Background())
	if err != nil || got != 1 {
		t.Fatalf("Acquire after reclamation = %v, %v; want 1, nil", got, err)
	}
}

// TestReclaimerOnExpiryHandsToWaiter drives the full expiry path: Done
// closes at the expiry commit, cleanup runs, and only then is the item
// handed directly to the oldest waiter.
func TestReclaimerOnExpiryHandsToWaiter(t *testing.T) {
	gate := make(chan struct{})
	reasonc := make(chan ReclaimReason, 1)

	p := NewWithOptions([]int{7}, WithReclaimer(func(v int, reason ReclaimReason) (int, bool) {
		reasonc <- reason
		<-gate
		return v + 1, true
	}))
	clock := &fakeClock{}
	p.newTimer = clock.factory

	l, err := p.AcquireWithTTL(context.Background(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	res := make(chan int, 1)
	go func() {
		v, err := p.Acquire(context.Background())
		if err != nil {
			t.Errorf("waiter: %v", err)
			return
		}
		res <- v
	}()

	waitForWaiters(t, p, 1)

	clock.timer(0).fire()
	requireDoneClosed(t, l) // termination signal precedes cleanup completion

	if r := recv(t, reasonc); r != ReclaimExpired {
		t.Fatalf("reason = %v, want expired", r)
	}

	close(gate)

	if v := recv(t, res); v != 8 {
		t.Fatalf("waiter received %v; want 8", v)
	}

	if got := availableLen(p); got != 0 {
		t.Fatalf("available = %d, want 0 (handoff must be direct)", got)
	}
}

func TestReclaimerRetiresSlot(t *testing.T) {
	p := NewWithOptions([]int{1, 2}, WithReclaimer(func(v int, _ ReclaimReason) (int, bool) {
		if v == 1 {
			return 0, false // broken beyond repair
		}
		return v, true
	}))

	a, _ := p.Acquire(context.Background())
	b, _ := p.Acquire(context.Background())
	p.Release(a)
	p.Release(b)

	// Only the healthy slot comes back.
	got, err := p.Acquire(context.Background())
	if err != nil || got != 2 {
		t.Fatalf("Acquire = %v, %v; want 2, nil", got, err)
	}

	// Wait for the retiring reclamation to commit, then verify the books.
	deadline := time.Now().Add(testTimeout)
	for {
		p.mu.Lock()
		reclaiming, retired := p.reclaiming, p.retired
		p.mu.Unlock()

		if reclaiming == 0 {
			if retired != 1 {
				t.Fatalf("retired = %d, want 1", retired)
			}
			break
		}

		if time.Now().After(deadline) {
			t.Fatal("reclamation never finished")
		}

		time.Sleep(time.Millisecond)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	if _, err := p.Acquire(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Acquire = %v; want DeadlineExceeded (retired slot must not return)", err)
	}
}

func TestCloseDisposesOwnedItems(t *testing.T) {
	var mu sync.Mutex
	disposed := map[string]ReclaimReason{}

	p := NewWithOptions([]string{"a", "b", "c"}, WithReclaimer(func(v string, reason ReclaimReason) (string, bool) {
		mu.Lock()
		disposed[v] = reason
		mu.Unlock()
		return v, true
	}))

	// "a" is held by an active TTL lease; "b" and "c" stay available.
	if _, err := p.AcquireWithTTL(context.Background(), time.Hour); err != nil {
		t.Fatal(err)
	}

	p.Close()

	// Close invokes the reclaimer synchronously for every pool-owned item,
	// so no waiting is needed here.
	mu.Lock()
	defer mu.Unlock()

	if len(disposed) != 3 {
		t.Fatalf("disposed %d items, want 3: %v", len(disposed), disposed)
	}

	for v, r := range disposed {
		if r != ReclaimClosed {
			t.Fatalf("item %q disposed with reason %v, want closed", v, r)
		}
	}
}

func TestCloseDoesNotDisposeHeldOrdinaryItem(t *testing.T) {
	var mu sync.Mutex
	var disposed []int

	p := NewWithOptions([]int{1, 2}, WithReclaimer(func(v int, _ ReclaimReason) (int, bool) {
		mu.Lock()
		disposed = append(disposed, v)
		mu.Unlock()
		return v, true
	}))

	held, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	p.Close()
	p.Release(held) // no-op after close: no reclaim either

	mu.Lock()
	defer mu.Unlock()

	if len(disposed) != 1 || disposed[0] != 2 {
		t.Fatalf("disposed = %v, want [2] (held item belongs to its holder)", disposed)
	}
}

// TestReclaimInFlightAtCloseIsDisposed: a reclamation that finishes with
// (value, true) after Close returns ownership to a pool that can no longer
// accept it, so the value must get a final ReclaimClosed disposal call —
// otherwise a real resource would leak on the shutdown path.
func TestReclaimInFlightAtCloseIsDisposed(t *testing.T) {
	gate := make(chan struct{})

	var mu sync.Mutex
	var calls []ReclaimReason

	p := NewWithOptions([]int{1}, WithReclaimer(func(v int, reason ReclaimReason) (int, bool) {
		mu.Lock()
		calls = append(calls, reason)
		mu.Unlock()

		if reason == ReclaimReleased {
			<-gate
		}

		return v, true
	}))

	v, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	p.Release(v) // reclamation starts and blocks on the gate

	p.Close() // owns nothing yet; must not wait for the in-flight reclamation

	// The gated callback (and its coming disposal) must stay visible to
	// monitoring: Closed with Reclaiming 0 has to mean "no reclaimer code
	// is running".
	if got := p.Stats(); got != (Stats{Capacity: 1, Reclaiming: 1, Closed: true}) {
		t.Fatalf("Stats with reclamation in flight after Close = %+v", got)
	}

	close(gate)

	deadline := time.Now().Add(testTimeout)
	for {
		p.mu.Lock()
		reclaiming, items := p.reclaiming, len(p.items)
		p.mu.Unlock()

		if reclaiming == 0 {
			if items != 0 {
				t.Fatal("reclaimed item was requeued into a closed pool")
			}
			break
		}

		if time.Now().After(deadline) {
			t.Fatal("reclamation never finished")
		}

		time.Sleep(time.Millisecond)
	}

	waitFor := func(want int) {
		t.Helper()
		deadline := time.Now().Add(testTimeout)
		for {
			mu.Lock()
			n := len(calls)
			mu.Unlock()
			if n >= want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("reclaimer called %d times, want %d", n, want)
			}
			time.Sleep(time.Millisecond)
		}
	}
	waitFor(2)

	mu.Lock()
	defer mu.Unlock()

	if len(calls) != 2 || calls[0] != ReclaimReleased || calls[1] != ReclaimClosed {
		t.Fatalf("calls = %v, want [released closed]", calls)
	}
}

// TestRetireInFlightAtCloseNotDisposed: a retiring (false) result means the
// callback already declared the value dead; closing must not trigger a
// second, double-disposing callback.
func TestRetireInFlightAtCloseNotDisposed(t *testing.T) {
	gate := make(chan struct{})
	var calls atomic.Int32

	p := NewWithOptions([]int{1}, WithReclaimer(func(_ int, _ ReclaimReason) (int, bool) {
		calls.Add(1)
		<-gate
		return 0, false
	}))

	v, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	p.Release(v)

	p.Close()
	close(gate)

	deadline := time.Now().Add(testTimeout)
	for {
		p.mu.Lock()
		reclaiming := p.reclaiming
		p.mu.Unlock()

		if reclaiming == 0 {
			break
		}

		if time.Now().After(deadline) {
			t.Fatal("reclamation never finished")
		}

		time.Sleep(time.Millisecond)
	}

	if n := calls.Load(); n != 1 {
		t.Fatalf("reclaimer called %d times, want 1 (retired value must not be disposed again)", n)
	}
}

func TestStatsReclaimingAndRetired(t *testing.T) {
	gate := make(chan struct{})

	p := NewWithOptions([]int{1}, WithReclaimer(func(int, ReclaimReason) (int, bool) {
		<-gate
		return 0, false // retire
	}))

	v, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	p.Release(v)

	if got := p.Stats(); got.Reclaiming != 1 || got.Retired != 0 || got.Available != 0 {
		t.Fatalf("Stats during reclamation = %+v", got)
	}

	close(gate)

	deadline := time.Now().Add(testTimeout)
	for {
		got := p.Stats()
		if got.Reclaiming == 0 {
			want := Stats{Capacity: 1, Retired: 1}
			if got != want {
				t.Fatalf("Stats after retirement = %+v, want %+v", got, want)
			}
			break
		}

		if time.Now().After(deadline) {
			t.Fatal("reclamation never finished")
		}

		time.Sleep(time.Millisecond)
	}
}

// TestStatsCountsCloseDisposals: the synchronous ReclaimClosed callbacks run
// by Close must be visible in Stats.Reclaiming while they execute, so a
// shutdown gate can wait for disposal to finish.
func TestStatsCountsCloseDisposals(t *testing.T) {
	gate := make(chan struct{})
	entered := make(chan struct{}, 2)

	p := NewWithOptions([]int{1, 2}, WithReclaimer(func(v int, _ ReclaimReason) (int, bool) {
		entered <- struct{}{}
		<-gate
		return v, true
	}))

	closedc := make(chan struct{})
	go func() {
		p.Close()
		close(closedc)
	}()

	// Close disposes the two available items one at a time; while the first
	// callback is running, both disposals are still pending.
	recv(t, entered)
	if got := p.Stats(); got != (Stats{Capacity: 2, Reclaiming: 2, Closed: true}) {
		t.Fatalf("Stats during close disposal = %+v", got)
	}

	close(gate)
	recv(t, closedc)

	if got := p.Stats(); got != (Stats{Capacity: 2, Closed: true}) {
		t.Fatalf("Stats after close disposal = %+v", got)
	}
}

func TestReclaimerStressAccounting(t *testing.T) {
	const capN = 3

	p := NewWithOptions([]int{0, 1, 2}, WithReclaimer(func(v int, _ ReclaimReason) (int, bool) {
		runtime.Gosched()
		return v, true
	}))

	var wg sync.WaitGroup

	for g := 0; g < 6; g++ {
		wg.Add(1)

		go func(seed int64) {
			defer wg.Done()

			rng := rand.New(rand.NewSource(seed))

			for i := 0; i < 40; i++ {
				switch rng.Intn(3) {
				case 0: // ordinary acquire and release
					v, err := p.Acquire(context.Background())
					if err != nil {
						t.Errorf("Acquire: %v", err)
						return
					}
					p.Release(v)
				case 1: // TTL lease released promptly (may lose to expiry)
					l, err := p.AcquireWithTTL(context.Background(), time.Millisecond)
					if err != nil {
						t.Errorf("AcquireWithTTL: %v", err)
						return
					}
					l.Release()
				case 2: // TTL lease abandoned; reclamation returns it
					if _, err := p.AcquireWithTTL(context.Background(), time.Millisecond); err != nil {
						t.Errorf("AcquireWithTTL: %v", err)
						return
					}
				}

				if i%10 == 0 {
					checkAccounting(t, p, capN)
				}
			}
		}(int64(g))
	}

	wg.Wait()

	// Every lease expires and every reclamation completes; the pool must
	// drain back to fully available.
	deadline := time.Now().Add(testTimeout)
	for {
		p.mu.Lock()
		balanced := len(p.items) == capN && p.ordinary == 0 &&
			len(p.leases) == 0 && p.reclaiming == 0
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
}
