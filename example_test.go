package pool_test

import (
	"context"
	"fmt"
	"time"

	pool "github.com/YuriBuerov/lease-pool"
)

// ExamplePool shows ordinary acquisition: the caller owns the item until it
// releases it back to the pool.
func ExamplePool() {
	p := pool.New([]string{"conn-a", "conn-b"})
	defer p.Close()

	conn, err := p.Acquire(context.Background())
	if err != nil {
		fmt.Println("acquire failed:", err)
		return
	}

	fmt.Println("using", conn)
	p.Release(conn)

	// Output:
	// using conn-a
}

// ExamplePool_AcquireWithTTL shows an expiring lease: when the holder misses
// the deadline, the pool reclaims the item for other acquirers and the late
// release is rejected.
func ExamplePool_AcquireWithTTL() {
	p := pool.New([]string{"snapshot-slot"})
	defer p.Close()

	lease, err := p.AcquireWithTTL(context.Background(), 25*time.Millisecond)
	if err != nil {
		fmt.Println("acquire failed:", err)
		return
	}

	fmt.Println("leased:", lease.Value())

	<-lease.Done() // the holder misses the TTL; the pool reclaims the slot
	fmt.Println("late release accepted:", lease.Release())

	next, err := p.Acquire(context.Background())
	if err != nil {
		fmt.Println("reacquire failed:", err)
		return
	}

	fmt.Println("reacquired:", next)

	// Output:
	// leased: snapshot-slot
	// late release accepted: false
	// reacquired: snapshot-slot
}

// ExampleLease_Release shows that a lease has exactly one successful release.
func ExampleLease_Release() {
	p := pool.New([]int{1})
	defer p.Close()

	lease, err := p.AcquireWithTTL(context.Background(), time.Minute)
	if err != nil {
		fmt.Println("acquire failed:", err)
		return
	}

	fmt.Println("released:", lease.Release())
	fmt.Println("released again:", lease.Release())

	// Output:
	// released: true
	// released again: false
}
