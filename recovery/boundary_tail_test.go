package recovery

import (
	"errors"
	"os"
	"testing"
)

// TestJournalRepairTruncatedTailAllowsCleanAppend verifies that a torn final
// record (half-written boundary marker) is removed at the chain prefix boundary
// and that the next Append produces a valid, continuous hash chain.
func TestJournalRepairTruncatedTailAllowsCleanAppend(t *testing.T) {
	j, err := NewJournal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	runID := "r-tail"
	if _, err := j.Append(runID, "run_created", "", "", map[string]string{"x": "y"}); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append(runID, "step_succeeded", "gate", "try-1", nil); err != nil {
		t.Fatal(err)
	}

	// Simulate a crash mid-append of a boundary marker.
	f, err := os.OpenFile(j.EventPath(runID), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"seq":3,"type":"boundary_committed","step_id":"gate"`); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := j.Replay(runID); !errors.Is(err, ErrTruncatedTail) {
		t.Fatalf("expected truncated tail, got %v", err)
	}
	repaired, err := j.RepairTruncatedTail(runID)
	if err != nil || !repaired {
		t.Fatalf("repair=%v err=%v", repaired, err)
	}
	events, err := j.Replay(runID)
	if err != nil || len(events) != 2 {
		t.Fatalf("after repair events=%d err=%v", len(events), err)
	}
	repairedAgain, err := j.RepairTruncatedTail(runID)
	if err != nil || repairedAgain {
		t.Fatalf("clean journal should not repair: repaired=%v err=%v", repairedAgain, err)
	}

	// Appending after repair must chain onto record 2, not merge with the fragment.
	marker, err := j.Append(runID, "boundary_committed", "gate", "try-1", map[string]string{"boundary_step": "gate"})
	if err != nil {
		t.Fatal(err)
	}
	if marker.Seq != 3 {
		t.Fatalf("marker seq=%d, want 3", marker.Seq)
	}
	events, err = j.Replay(runID)
	if err != nil {
		t.Fatalf("chain invalid after append: %v", err)
	}
	if len(events) != 3 || events[2].Type != "boundary_committed" || events[2].PrevHash != events[1].Hash {
		t.Fatalf("unexpected chain: %+v", events)
	}

	// Append itself is self-healing when a torn tail is present.
	f, err = os.OpenFile(j.EventPath(runID), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"seq":4,"type":"boundary_committed"`); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if _, err := j.Append(runID, "run_completed", "", "", nil); err != nil {
		t.Fatalf("Append should self-heal torn tail: %v", err)
	}
	if _, err := j.Replay(runID); err != nil {
		t.Fatalf("chain must remain valid after self-healing append: %v", err)
	}
}
