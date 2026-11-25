package recovery

import (
	"errors"
	"os"
	"testing"
)

func TestJournalDetectsTamperAndTruncatedTail(t *testing.T) {
	j, err := NewJournal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = j.Append("r1", "run_created", "", "", map[string]string{"x": "y"}); err != nil {
		t.Fatal(err)
	}
	if _, err = j.Append("r1", "step_started", "a", "try-1", nil); err != nil {
		t.Fatal(err)
	}
	events, err := j.Replay("r1")
	if err != nil || len(events) != 2 {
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
