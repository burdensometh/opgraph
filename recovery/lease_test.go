package recovery

import (
	"errors"
	"testing"
	"time"
)

type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newTestLeaseStore(t *testing.T) (*LeaseStore, *fakeClock) {
	t.Helper()
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	return NewLeaseStore(t.TempDir()).WithClock(clock.now), clock
}

func TestAcquireRejectsLiveForeignLeaseButAllowsTakeoverAfterExpiry(t *testing.T) {
	store, clock := newTestLeaseStore(t)
	first, err := store.Acquire("r1", "worker-a", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if first.Generation != 1 {
		t.Fatalf("first generation=%d", first.Generation)
	}
	if _, err := store.Acquire("r1", "worker-b", time.Minute); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("expected ErrLeaseHeld, got %v", err)
	}
	clock.advance(time.Minute + time.Second)
	second, err := store.Acquire("r1", "worker-b", time.Minute)
	if err != nil {
		t.Fatalf("takeover after expiry should succeed: %v", err)
	}
	if second.Generation != 2 || second.Owner != "worker-b" {
		t.Fatalf("takeover lease=%#v", second)
	}
	// The old holder's fence now fails closed.
	if err := store.Validate("r1", Fence{Generation: first.Generation, Owner: "worker-a"}); !errors.Is(err, ErrLeaseFenced) {
		t.Fatalf("old holder validate: %v", err)
	}
	if err := store.Validate("r1", Fence{Generation: second.Generation, Owner: "worker-b"}); err != nil {
		t.Fatalf("new holder validate: %v", err)
	}
}

func TestGenerationIsMonotonicAcrossRelease(t *testing.T) {
	store, _ := newTestLeaseStore(t)
	first, err := store.Acquire("r2", "worker-a", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Release("r2", first.Owner, first.Generation); err != nil {
		t.Fatal(err)
	}
	// The released record is retained; Validate denies it but Acquire bumps the
	// generation rather than resetting to 1.
	if err := store.Validate("r2", Fence{Generation: first.Generation, Owner: first.Owner}); !errors.Is(err, ErrLeaseReleased) {
		t.Fatalf("released fence: %v", err)
	}
	current, err := store.Current("r2")
	if err != nil || !current.Released || current.Generation != 1 {
		t.Fatalf("released record=%#v err=%v", current, err)
	}
	second, err := store.Acquire("r2", "worker-b", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if second.Generation != 2 {
		t.Fatalf("generation after release=%d, want 2", second.Generation)
	}
}

func TestRenewIsCompareAndSwap(t *testing.T) {
	store, clock := newTestLeaseStore(t)
	first, err := store.Acquire("r3", "worker-a", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	clock.advance(30 * time.Second)
	renewed, err := store.Renew("r3", "worker-a", first.Generation, time.Minute)
	if err != nil {
		t.Fatalf("renew same generation: %v", err)
	}
	if !renewed.ExpiresAt.Equal(clock.now().Add(time.Minute)) {
		t.Fatalf("expiry not extended: %s", renewed.ExpiresAt)
	}
	if renewed.Generation != first.Generation {
		t.Fatalf("renewal must not change generation: %d", renewed.Generation)
	}
	// A different owner cannot renew someone else's lease.
	if _, err := store.Renew("r3", "worker-b", first.Generation, time.Minute); !errors.Is(err, ErrLeaseFenced) {
		t.Fatalf("foreign renew: %v", err)
	}
	// A stale generation cannot renew after a takeover.
	clock.advance(2 * time.Minute)
	second, err := store.Acquire("r3", "worker-b", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Renew("r3", "worker-a", first.Generation, time.Minute); !errors.Is(err, ErrLeaseFenced) {
		t.Fatalf("superseded renew: %v", err)
	}
	// Expired lease cannot be renewed either.
	clock.advance(2 * time.Minute)
	if _, err := store.Renew("r3", "worker-b", second.Generation, time.Minute); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("expired renew: %v", err)
	}
}

func TestRenewRejectsReleasedLease(t *testing.T) {
	store, _ := newTestLeaseStore(t)
	lease, err := store.Acquire("r4", "worker-a", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Release("r4", lease.Owner, lease.Generation); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Renew("r4", lease.Owner, lease.Generation, time.Minute); !errors.Is(err, ErrLeaseReleased) {
		t.Fatalf("renew after release: %v", err)
	}
}

func TestReleaseCannotOverwriteNewerLease(t *testing.T) {
	store, clock := newTestLeaseStore(t)
	first, err := store.Acquire("r5", "worker-a", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	clock.advance(2 * time.Minute)
	second, err := store.Acquire("r5", "worker-b", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	// The old holder comes back and tries to release its stale generation.
	if err := store.Release("r5", first.Owner, first.Generation); !errors.Is(err, ErrLeaseFenced) {
		t.Fatalf("stale release: %v", err)
	}
	current, err := store.Current("r5")
	if err != nil {
		t.Fatal(err)
	}
	if current.Generation != second.Generation || current.Released {
		t.Fatalf("newer lease was disturbed by stale release: %#v", current)
	}
	// Releasing the actual current generation works.
	if err := store.Release("r5", second.Owner, second.Generation); err != nil {
		t.Fatalf("current release: %v", err)
	}
	if err := store.Release("r5", second.Owner, second.Generation); err != nil {
		t.Fatalf("releasing twice should be idempotent: %v", err)
	}
}

func TestValidateRejectsExpiredAndUnknownRuns(t *testing.T) {
	store, clock := newTestLeaseStore(t)
	lease, err := store.Acquire("r6", "worker-a", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Validate("r6", Fence{Generation: lease.Generation, Owner: lease.Owner}); err != nil {
		t.Fatalf("valid fence: %v", err)
	}
	clock.advance(time.Minute + time.Second)
	if err := store.Validate("r6", Fence{Generation: lease.Generation, Owner: lease.Owner}); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("expired validate: %v", err)
	}
	if err := store.Validate("missing", Fence{Generation: 1, Owner: "x"}); !errors.Is(err, ErrLeaseFenced) {
		t.Fatalf("unknown run validate: %v", err)
	}
	if err := store.Validate("r6", Fence{}); err == nil {
		t.Fatal("zero fence must be rejected")
	}
}
