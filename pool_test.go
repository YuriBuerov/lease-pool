package pool

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// testTimeout bounds every wait in the tests; it is a failure guard, never a
// synchronization mechanism.
const testTimeout = 5 * time.Second

// waitForWaiters blocks until exactly n waiters are queued on p. Tests need
// to observe that a concurrent Acquire has registered before acting on it;
// polling synchronized pool state is confined to this helper.
func waitForWaiters[T any](t *testing.T, p *Pool[T], n int) {
	t.Helper()

	deadline := time.Now().Add(testTimeout)

	for {
		p.mu.Lock()

		c := 0

		for w := p.head; w != nil; w = w.next {
			c++
		}

		p.mu.Unlock()

		if c == n {
			return
		}

		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d queued waiters, have %d", n, c)
		}

		time.Sleep(200 * time.Microsecond)
	}
}

func availableLen[T any](p *Pool[T]) int {
	p.mu.Lock()
	defer p.mu.Unlock()

	return len(p.items)
}

// recv receives from ch or fails the test after testTimeout.
func recv[V any](t *testing.T, ch <-chan V) V {
	t.Helper()

	select {
	case v := <-ch:
		return v
	case <-time.After(testTimeout):
		t.Fatal("timed out waiting on channel")
		panic("unreachable")
	}
}

func TestNewPrefillAndBlock(t *testing.T) {
	p := New([]int{1, 2, 3})

	for want := 1; want <= 3; want++ {
		got, err := p.Acquire(context.Background())
		if err != nil || got != want {
			t.Fatalf("Acquire = %v, %v; want %v, nil", got, err, want)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	if _, err := p.Acquire(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Acquire on exhausted pool = %v; want DeadlineExceeded", err)
	}

	p.Release(2)

	got, err := p.Acquire(context.Background())
	if err != nil || got != 2 {
		t.Fatalf("Acquire after Release = %v, %v; want 2, nil", got, err)
	}
}

func TestNewCopiesSlice(t *testing.T) {
	src := []int{1, 2, 3}
	p := New(src)
	src[0] = 99
	src = append(src[:1], 100)
	_ = src

	for want := 1; want <= 3; want++ {
		got, err := p.Acquire(context.Background())
		if err != nil || got != want {
			t.Fatalf("Acquire = %v, %v; want %v, nil (pool affected by slice mutation)", got, err, want)
		}
	}
}

func TestNewNilAndEmpty(t *testing.T) {
	for name, p := range map[string]*Pool[int]{"nil": New[int](nil), "empty": New([]int{})} {
		if got := availableLen(p); got != 0 {
			t.Fatalf("%s: available = %d, want 0", name, got)
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if _, err := p.Acquire(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("%s: Acquire with cancelled ctx = %v; want Canceled", name, err)
		}

		dctx, dcancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		if _, err := p.Acquire(dctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("%s: Acquire = %v; want DeadlineExceeded", name, err)
		}

		dcancel()
		p.Close()

		if _, err := p.Acquire(context.Background()); !errors.Is(err, ErrPoolClosed) {
			t.Fatalf("%s: Acquire after Close = %v; want ErrPoolClosed", name, err)
		}
	}
}

func TestZeroValuePool(t *testing.T) {
	var p Pool[int]
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	if _, err := p.Acquire(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("zero-value Acquire = %v; want DeadlineExceeded", err)
	}

	p.Close()

	if _, err := p.Acquire(context.Background()); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("zero-value Acquire after Close = %v; want ErrPoolClosed", err)
	}
}

func TestZeroAndNilPointerItems(t *testing.T) {
	pz := New([]int{0})
	got, err := pz.Acquire(context.Background())
	if err != nil || got != 0 {
		t.Fatalf("Acquire zero item = %v, %v; want 0, nil", got, err)
	}

	pn := New([]*int{nil})
	ptr, err := pn.Acquire(context.Background())
	if err != nil || ptr != nil {
		t.Fatalf("Acquire nil-pointer item = %v, %v; want nil, nil", ptr, err)
	}

	pn.Release(ptr)
}

func TestDuplicateItems(t *testing.T) {
	p := New([]int{7, 7})

	for i := 0; i < 2; i++ {
		got, err := p.Acquire(context.Background())
		if err != nil || got != 7 {
			t.Fatalf("Acquire duplicate = %v, %v; want 7, nil", got, err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	if _, err := p.Acquire(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("third Acquire = %v; want DeadlineExceeded (duplicates are separate capacity)", err)
	}
}

func TestBlockedAcquireWakesOnRelease(t *testing.T) {
	p := New([]string{"x"})

	held, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	got := make(chan string, 1)
	go func() {
		v, err := p.Acquire(context.Background())
		if err != nil {
			t.Errorf("blocked Acquire = %v", err)
			return
		}

		got <- v
	}()

	waitForWaiters(t, p, 1)

	p.Release(held)
	if v := recv(t, got); v != "x" {
		t.Fatalf("woken Acquire = %q; want %q", v, "x")
	}
}

func TestCapacityNeverExceeded(t *testing.T) {
	type resource struct{ inUse atomic.Bool }
	const capN = 4
	items := make([]*resource, capN)

	for i := range items {
		items[i] = &resource{}
	}

	p := New(items)

	var active atomic.Int32
	var wg sync.WaitGroup

	for g := 0; g < 32; g++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for i := 0; i < 50; i++ {
				r, err := p.Acquire(context.Background())
				if err != nil {
					t.Errorf("Acquire = %v", err)
					return
				}

				if n := active.Add(1); n > capN {
					t.Errorf("active leases = %d, capacity %d", n, capN)
				}

				if !r.inUse.CompareAndSwap(false, true) {
					t.Error("item leased to two holders at once")
				}

				runtime.Gosched()

				if !r.inUse.CompareAndSwap(true, false) {
					t.Error("item ownership corrupted")
				}

				active.Add(-1)
				p.Release(r)
			}
		}()
	}

	wg.Wait()

	if got := availableLen(p); got != capN {
		t.Fatalf("available after stress = %d, want %d", got, capN)
	}
}

func TestAcquirePreCancelledConsumesNothing(t *testing.T) {
	p := New([]int{42})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := p.Acquire(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Acquire = %v; want Canceled", err)
	}

	got, err := p.Acquire(context.Background())
	if err != nil || got != 42 {
		t.Fatalf("item was consumed by failed Acquire: got %v, %v", got, err)
	}
}

func TestQueuedCancellation(t *testing.T) {
	p := New([]int{1})
	held, _ := p.Acquire(context.Background())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errc := make(chan error, 1)

	go func() {
		_, err := p.Acquire(ctx)
		errc <- err
	}()

	waitForWaiters(t, p, 1)

	cancel()

	if err := recv(t, errc); !errors.Is(err, context.Canceled) {
		t.Fatalf("queued Acquire = %v; want Canceled", err)
	}

	waitForWaiters(t, p, 0) // cancelled waiter removed from the queue

	p.Release(held)
	if got := availableLen(p); got != 1 {
		t.Fatalf("available = %d, want 1 (release must not go to a cancelled waiter)", got)
	}
}

func TestQueuedDeadline(t *testing.T) {
	p := New[int](nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	if _, err := p.Acquire(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("queued Acquire = %v; want DeadlineExceeded", err)
	}
}

func TestCancelledWaiterDoesNotSteal(t *testing.T) {
	p := New([]int{1})
	held, _ := p.Acquire(context.Background())

	ctxB, cancelB := context.WithCancel(context.Background())
	errB := make(chan error, 1)

	go func() {
		_, err := p.Acquire(ctxB)
		errB <- err
	}()

	waitForWaiters(t, p, 1)
	cancelB()

	if err := recv(t, errB); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled waiter = %v; want Canceled", err)
	}

	resC := make(chan int, 1)

	go func() {
		v, err := p.Acquire(context.Background())
		if err != nil {
			t.Errorf("waiter C: %v", err)
			return
		}
		resC <- v
	}()

	waitForWaiters(t, p, 1)

	p.Release(held)
	if v := recv(t, resC); v != 1 {
		t.Fatalf("waiter C received %v; want 1", v)
	}
}

func TestCancelReleaseRace(t *testing.T) {
	for i := 0; i < 300; i++ {
		p := New([]int{i})
		held, _ := p.Acquire(context.Background())

		ctx, cancel := context.WithCancel(context.Background())
		res := make(chan error, 1)

		go func() {
			v, err := p.Acquire(ctx)
			if err == nil {
				p.Release(v)
			}
			res <- err
		}()

		waitForWaiters(t, p, 1)

		var wg sync.WaitGroup
		wg.Add(2)

		go func() { defer wg.Done(); cancel() }()
		go func() { defer wg.Done(); p.Release(held) }()

		wg.Wait()

		err := recv(t, res)
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("iteration %d: waiter = %v; want nil or Canceled", i, err)
		}

		if got := availableLen(p); got != 1 {
			t.Fatalf("iteration %d: available = %d, want 1 (item lost or duplicated)", i, got)
		}
	}
}

func TestCloseUnblocksManyWaiters(t *testing.T) {
	p := New[int](nil)
	const n = 8
	errs := make(chan error, n)

	for i := 0; i < n; i++ {
		go func() {
			_, err := p.Acquire(context.Background())
			errs <- err
		}()
	}

	waitForWaiters(t, p, n)

	p.Close()

	for i := 0; i < n; i++ {
		if err := recv(t, errs); !errors.Is(err, ErrPoolClosed) {
			t.Fatalf("waiter %d = %v; want ErrPoolClosed", i, err)
		}
	}
}

func TestCloseIdempotentAndConcurrent(t *testing.T) {
	p := New([]int{1, 2})
	var wg sync.WaitGroup

	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.Close()
		}()
	}

	wg.Wait()
	p.Close()

	if _, err := p.Acquire(context.Background()); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("Acquire after Close = %v; want ErrPoolClosed", err)
	}

	if _, err := p.AcquireWithTTL(context.Background(), time.Second); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("AcquireWithTTL after Close = %v; want ErrPoolClosed", err)
	}
}

func TestReleaseAfterCloseIsNoop(t *testing.T) {
	p := New([]int{1})
	held, _ := p.Acquire(context.Background())

	p.Close()
	p.Release(held) // must not panic and must return promptly

	if _, err := p.Acquire(context.Background()); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("Acquire = %v; want ErrPoolClosed (release after close must be discarded)", err)
	}
}

func TestClosedBeatsCancelledContextAtEntry(t *testing.T) {
	p := New([]int{1})
	p.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := p.Acquire(ctx); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("Acquire = %v; want ErrPoolClosed to take precedence", err)
	}
}

func TestDeliveryCloseRace(t *testing.T) {
	for i := 0; i < 300; i++ {
		p := New([]int{1})
		held, _ := p.Acquire(context.Background())

		res := make(chan error, 1)
		go func() {
			_, err := p.Acquire(context.Background())
			res <- err
		}()

		waitForWaiters(t, p, 1)

		var wg sync.WaitGroup
		wg.Add(2)

		go func() { defer wg.Done(); p.Release(held) }()
		go func() { defer wg.Done(); p.Close() }()

		wg.Wait()

		if err := recv(t, res); err != nil && !errors.Is(err, ErrPoolClosed) {
			t.Fatalf("iteration %d: waiter = %v; want success or ErrPoolClosed", i, err)
		}
	}
}

// fifoLauncher starts an acquirer goroutine that reports its result and, on
// success, holds the item until its proceed channel is closed.
type fifoResult struct {
	label string
	err   error
}

func fifoLaunch[T any](t *testing.T, p *Pool[T], ctx context.Context, label string, results chan<- fifoResult, proceed <-chan struct{}) {
	t.Helper()

	go func() {
		v, err := p.Acquire(ctx)

		results <- fifoResult{label, err}

		if err == nil {
			<-proceed
			p.Release(v)
		}
	}()
}

func TestFIFOOrder(t *testing.T) {
	p := New([]int{7})
	held, _ := p.Acquire(context.Background())

	results := make(chan fifoResult, 3)
	proceed := map[string]chan struct{}{}

	for i, label := range []string{"A", "B", "C"} {
		proceed[label] = make(chan struct{})
		fifoLaunch(t, p, context.Background(), label, results, proceed[label])
		waitForWaiters(t, p, i+1)
	}

	p.Release(held)

	for _, want := range []string{"A", "B", "C"} {
		r := recv(t, results)
		if r.err != nil || r.label != want {
			t.Fatalf("delivery = %q (err %v); want %q", r.label, r.err, want)
		}

		close(proceed[r.label])
	}
}

func TestFIFOSkipsCancelledWaiter(t *testing.T) {
	p := New([]int{7})
	held, _ := p.Acquire(context.Background())

	results := make(chan fifoResult, 3)
	proceed := map[string]chan struct{}{
		"A": make(chan struct{}),
		"B": make(chan struct{}),
		"C": make(chan struct{}),
	}

	ctxB, cancelB := context.WithCancel(context.Background())
	defer cancelB()

	fifoLaunch(t, p, context.Background(), "A", results, proceed["A"])
	waitForWaiters(t, p, 1)
	fifoLaunch(t, p, ctxB, "B", results, proceed["B"])
	waitForWaiters(t, p, 2)
	fifoLaunch(t, p, context.Background(), "C", results, proceed["C"])
	waitForWaiters(t, p, 3)

	cancelB()

	if r := recv(t, results); r.label != "B" || !errors.Is(r.err, context.Canceled) {
		t.Fatalf("first result = %q (err %v); want cancelled B", r.label, r.err)
	}

	p.Release(held)

	for _, want := range []string{"A", "C"} {
		r := recv(t, results)
		if r.err != nil || r.label != want {
			t.Fatalf("delivery = %q (err %v); want %q", r.label, r.err, want)
		}

		close(proceed[r.label])
	}
}

func TestReleaseHandsOffDirectly(t *testing.T) {
	p := New([]int{1})
	held, _ := p.Acquire(context.Background())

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

	p.Release(held)
	if v := recv(t, got); v != 1 {
		t.Fatalf("waiter received %v; want 1", v)
	}

	// Direct handoff: the item never became generally available, so a
	// newcomer could not have barged past the queued waiter.
	if got := availableLen(p); got != 0 {
		t.Fatalf("available = %d, want 0 (release must hand off directly)", got)
	}
}

// TestSettleCancelled drives the post-cancellation re-check through each of
// its three states deterministically. The concurrent race tests above can
// reach the delivered and closed arms only probabilistically (the waiter's
// select usually observes the winning channel directly), but these arms are
// the guard against leaking a concurrently-assigned item, so they must be
// covered on every run.
func TestSettleCancelled(t *testing.T) {
	cancelled := func() context.Context {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		return ctx
	}

	t.Run("queued", func(t *testing.T) {
		p := New[int](nil)
		w := &waiter[int]{ready: make(chan struct{})}
		p.mu.Lock()
		p.enqueueWaiterLocked(w)
		p.mu.Unlock()

		_, _, err := p.settleCancelled(w, cancelled())
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("queued settle = %v; want Canceled", err)
		}

		waitForWaiters(t, p, 0) // waiter must have been unlinked
	})

	t.Run("delivered", func(t *testing.T) {
		p := New[int](nil)
		w := &waiter[int]{ready: make(chan struct{})}
		p.mu.Lock()
		p.enqueueWaiterLocked(w)
		p.returnItemLocked(5) // commits delivery to w while it is queued
		p.mu.Unlock()

		item, _, err := p.settleCancelled(w, cancelled())
		if err != nil || item != 5 {
			t.Fatalf("delivered settle = %v, %v; want 5, nil (assigned item leaked)", item, err)
		}
	})

	t.Run("closed", func(t *testing.T) {
		p := New[int](nil)
		w := &waiter[int]{ready: make(chan struct{})}
		p.mu.Lock()
		p.enqueueWaiterLocked(w)
		p.mu.Unlock()
		p.Close()

		_, _, err := p.settleCancelled(w, cancelled())
		if !errors.Is(err, ErrPoolClosed) {
			t.Fatalf("closed settle = %v; want ErrPoolClosed", err)
		}
	})
}

func TestStatsLifecycle(t *testing.T) {
	p := New([]int{1, 2, 3})

	assertStats := func(want Stats) {
		t.Helper()
		if got := p.Stats(); got != want {
			t.Fatalf("Stats = %+v, want %+v", got, want)
		}
	}

	assertStats(Stats{Capacity: 3, Available: 3})

	v1, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	assertStats(Stats{Capacity: 3, Available: 2, OrdinaryLeases: 1})

	l, err := p.AcquireWithTTL(context.Background(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	assertStats(Stats{Capacity: 3, Available: 1, OrdinaryLeases: 1, TTLLeases: 1})

	if _, err := p.Acquire(context.Background()); err != nil {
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
	assertStats(Stats{Capacity: 3, OrdinaryLeases: 2, TTLLeases: 1, Waiting: 1})

	p.Release(v1) // direct handoff: ordinary count is unchanged, waiter gone
	recv(t, got)
	assertStats(Stats{Capacity: 3, OrdinaryLeases: 2, TTLLeases: 1})

	if !l.Release() {
		t.Fatal("lease Release = false")
	}
	assertStats(Stats{Capacity: 3, Available: 1, OrdinaryLeases: 2})

	p.Close()
	assertStats(Stats{Capacity: 3, Closed: true})
}

func TestStatsCancelledWaiter(t *testing.T) {
	p := New[int](nil)

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		_, err := p.Acquire(ctx)
		errc <- err
	}()
	waitForWaiters(t, p, 1)

	if got := p.Stats().Waiting; got != 1 {
		t.Fatalf("Waiting = %d, want 1", got)
	}

	cancel()
	if err := recv(t, errc); !errors.Is(err, context.Canceled) {
		t.Fatalf("Acquire = %v; want Canceled", err)
	}

	if got := p.Stats().Waiting; got != 0 {
		t.Fatalf("Waiting after cancellation = %d, want 0", got)
	}
}

func TestStatsZeroValuePool(t *testing.T) {
	var p Pool[int]
	if got := p.Stats(); got != (Stats{}) {
		t.Fatalf("zero-value Stats = %+v, want zero", got)
	}
}

func TestReleaseUnmatchedPanics(t *testing.T) {
	p := New([]int{1})
	defer func() {
		if recover() == nil {
			t.Fatal("Release with no outstanding lease did not panic")
		}
	}()

	p.Release(99)
}

func TestNilContextPanics(t *testing.T) {
	p := New([]int{1})
	defer func() {
		if recover() == nil {
			t.Fatal("Acquire(nil) did not panic")
		}
	}()

	var ctx context.Context
	_, _ = p.Acquire(ctx)
}
