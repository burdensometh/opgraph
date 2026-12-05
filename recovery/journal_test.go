package recovery

import (
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"
)

func TestJournalDetectsTamperAndTruncatedTail(t *testing.T) {
	j, err := NewJournal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = j.Append("r1", "run_created", "", "", map[string]string{"x": "y"}, Fence{}); err != nil {
		t.Fatal(err)
	}
	// run_created is the only event allowed without a fence; every later event
	// requires one, so the journal refuses a bare second append.
	if _, err = j.Append("r1", "step_started", "a", "try-1", nil, Fence{}); !errors.Is(err, ErrEventFenced) {
		t.Fatalf("expected ErrEventFenced for unfenced append, got %v", err)
	}
	events, err := j.Replay("r1")
	if err != nil || len(events) != 1 {
		t.Fatalf("events=%d err=%v", len(events), err)
	}
	f, err := os.OpenFile(j.EventPath("r1"), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString("{\"seq\":3")
	_ = f.Close()
	_, err = j.Replay("r1")
	if !errors.Is(err, ErrTruncatedTail) {
		t.Fatalf("got %v", err)
	}
}

func TestJournalFencesEventsAgainstLeaseGenerations(t *testing.T) {
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	j, err := NewJournal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	leases := NewLeaseStore(j.root).WithClock(clock.now)
	j.BindLeaseStore(leases)

	if _, err := j.Append("r1", "run_created", "", "", map[string]string{"x": "y"}, Fence{}); err != nil {
		t.Fatal(err)
	}
	first, err := leases.Acquire("r1", "worker-a", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	fenceA := Fence{Generation: first.Generation, Owner: "worker-a"}
	if _, err := j.Append("r1", "run_started", "", "", nil, fenceA); err != nil {
		t.Fatalf("current generation append: %v", err)
	}
	// A forged generation never present in the lease is rejected by the live check.
	forged := Fence{Generation: 99, Owner: "worker-z"}
	if _, err := j.Append("r1", "step_started", "s1", "try-1", nil, forged); !errors.Is(err, ErrLeaseFenced) {
		t.Fatalf("forged generation append: %v", err)
	}
	// Lease expires and worker-b takes over generation 2.
	clock.advance(time.Minute + time.Second)
	second, err := leases.Acquire("r1", "worker-b", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append("r1", "run_resumed", "", "", nil, Fence{Generation: second.Generation, Owner: "worker-b"}); err != nil {
		t.Fatalf("new generation append: %v", err)
	}
	// The old holder ignores expiry and tries to write a terminal event anyway:
	// the live lease check denies it.
	if _, err := j.Append("r1", "run_completed", "", "", nil, fenceA); !errors.Is(err, ErrLeaseFenced) {
		t.Fatalf("stale holder append: %v", err)
	}
	events, err := j.Replay("r1")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range events[1:] {
		if e.Generation == 0 || e.LeaseOwner == "" {
			t.Fatalf("event %s missing fence provenance: %#v", e.Type, e)
		}
	}
	// Offline audit accepts the clean journal whose generations go 1, 1, 2.
	if err := j.VerifyFences("r1"); err != nil {
		t.Fatalf("fence audit on clean journal: %v", err)
	}
}

func TestVerifyFencesRejectsMissingAndRegressingGenerations(t *testing.T) {
	j, err := NewJournal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append("r9", "run_created", "", "", nil, Fence{}); err != nil {
		t.Fatal(err)
	}
	// Hand-craft events through the same hashing path so the chain stays valid
	// while fence semantics are violated.
	appendRaw := func(typ string, fence Fence) {
		t.Helper()
		evs, rerr := j.Replay("r9")
		if rerr != nil {
			t.Fatal(rerr)
		}
		var prev string
		if len(evs) > 0 {
			prev = evs[len(evs)-1].Hash
		}
		e := Event{Seq: uint64(len(evs) + 1), RunID: "r9", Type: typ, Generation: fence.Generation, LeaseOwner: fence.Owner, At: time.Now().UTC(), PrevHash: prev}
		e.Hash = hashEvent(e)
		line, _ := json.Marshal(e)
		f, ferr := os.OpenFile(j.EventPath("r9"), os.O_APPEND|os.O_WRONLY, 0o644)
		if ferr != nil {
			t.Fatal(ferr)
		}
		if _, werr := f.Write(append(line, '\n')); werr != nil {
			t.Fatal(werr)
		}
		f.Close()
	}
	appendRaw("step_started", Fence{})
	if err := j.VerifyFences("r9"); !errors.Is(err, ErrEventFenced) {
		t.Fatalf("missing generation audit: %v", err)
	}
	// Rewrite the journal with a regressing generation.
	_ = os.Remove(j.EventPath("r9"))
	if _, err := j.Append("r9", "run_created", "", "", nil, Fence{}); err != nil {
		t.Fatal(err)
	}
	appendRaw("run_started", Fence{Generation: 3, Owner: "a"})
	appendRaw("run_resumed", Fence{Generation: 2, Owner: "b"})
	if err := j.VerifyFences("r9"); !errors.Is(err, ErrEventFenced) {
		t.Fatalf("regression audit: %v", err)
	}
}
