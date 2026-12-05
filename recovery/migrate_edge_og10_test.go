package recovery

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

// TestOG10MixedSourceFileSeparatesV2Tail verifies a legacy stream whose tail
// already contains v2-shaped event lines is migrated for its v1 prefix and
// reports the mixed tail instead of failing the whole migration.
func TestOG10MixedSourceFileSeparatesV2Tail(t *testing.T) {
	root := t.TempDir()
	og10WriteResource(t, root, "mix.txt", "mix")
	source := filepath.Join(root, "legacy", "mixed.jsonl")
	if err := os.MkdirAll(filepath.Dir(source), 0o755); err != nil {
		t.Fatal(err)
	}
	lines := []string{
		`{"run":"mix-run","kind":"run_created","unix_ms":1704067200000}`,
		`{"run":"mix-run","kind":"step_succeeded","step":"s","attempt":"mix-a","unix_ms":1704067201000,"payload":{"path":"mix.txt","digest":"` + og10SHA256Hex("mix") + `"}}`,
		// A v2-format line already appended to the legacy stream tail.
		`{"seq":9,"run_id":"mix-run","type":"run_completed","at":"2024-01-01T00:00:02Z","hash":"deadbeef"}`,
	}
	if err := os.WriteFile(source, []byte(joinLines(lines)), 0o644); err != nil {
		t.Fatal(err)
	}
	report, err := MigrateV1(context.Background(), root, source)
	if err != nil {
		t.Fatalf("migration of mixed source: %v", err)
	}
	src := report.Files[0]
	if src.Records != 2 || src.MixedV2TailLines != 1 {
		t.Fatalf("source report wrong: %+v", src)
	}
	// The v1 prefix (plus its attribution event) is rebuilt; the v2 tail line
	// is not imported as a v1 record and does not create duplicates.
	if report.Runs[0].EventsAppended != 3 {
		t.Fatalf("appended=%d want 3", report.Runs[0].EventsAppended)
	}
	j, _ := NewJournal(filepath.Join(root, "state"))
	events, err := j.Replay("mix-run")
	if err != nil {
		t.Fatalf("chain invalid: %v", err)
	}
	if len(events) != 3 {
		t.Fatalf("events=%d want 3", len(events))
	}
}

// TestOG10AppendRepairsTornTail verifies the journal's native append path
// truncates a torn final record before chaining, so a write interrupted after a
// partial line cannot poison subsequent appends.
func TestOG10AppendRepairsTornTail(t *testing.T) {
	j, err := NewJournal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append("r", "run_created", "", "", map[string]string{"x": "y"}); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(j.EventPath("r"), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"seq":2,"type":"`); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	// Append must heal the partial tail and chain after the complete record.
	ev, err := j.Append("r", "run_completed", "", "", nil)
	if err != nil {
		t.Fatalf("Append after torn tail: %v", err)
	}
	if ev.Seq != 2 {
		t.Fatalf("new event seq=%d want 2", ev.Seq)
	}
	events, err := j.Replay("r")
	if err != nil {
		t.Fatalf("replay after self-heal: %v", err)
	}
	if len(events) != 2 || events[1].Type != "run_completed" {
		t.Fatalf("events wrong: %+v", events)
	}
}

func joinLines(lines []string) string {
	out := ""
	for _, l := range lines {
		out += l + "\n"
	}
	return out
}
