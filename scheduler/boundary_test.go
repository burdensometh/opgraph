package scheduler_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"opgraph/attempts"
	"opgraph/model"
	"opgraph/scheduler"
)

// og05ChainDefinition is a linear chain with a commit boundary on gate:
//
//	prep (write, committed prefix) -> gate (append, BOUNDARY) -> work (write,
//	current segment) -> boom (failing step, current segment)
func og05ChainDefinition() model.Definition {
	return model.Definition{ID: "og05-boundary-chain", Version: 1, Steps: []model.StepSpec{
		{ID: "prep", Operation: model.Operation{Kind: "write_file", Path: "og05/prep.txt", Content: "prep-committed\n"}},
		{ID: "gate", DependsOn: []string{"prep"}, CommitBoundary: true,
			Operation: model.Operation{Kind: "append_file", Path: "og05/gate.log", Content: "gate-committed\n"}},
		{ID: "work", DependsOn: []string{"gate"},
			Operation: model.Operation{Kind: "write_file", Path: "og05/segment.txt", Content: "segment-uncommitted"}},
		{ID: "boom", DependsOn: []string{"work"},
			Operation: model.Operation{Kind: "write_file", Path: "og05/boom.txt", Content: "boom"}},
	}}
}

func og05Contains(ids []string, want string) bool {
	for _, id := range ids {
		if id == want {
			return true
		}
	}
	return false
}

func og05ReadFile(t *testing.T, root, rel string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", rel))
	if err != nil {
		t.Fatalf("read %s: %v", rel, err)
	}
	return string(b)
}

func og05AssertAbsent(t *testing.T, root, rel string) {
	t.Helper()
	_, err := os.Stat(filepath.Join(root, "artifacts", "resources", rel))
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected %s to be removed, stat err=%v", rel, err)
	}
}

func og05JournalPath(root, runID string) string {
	return filepath.Join(root, "state", "runs", runID, "events.jsonl")
}

// TestOG05BoundaryScopesCompensationToCurrentSegment verifies the core contract:
// a failure after a durable boundary compensates only the uncommitted segment;
// boundary-prefixed resources survive and their artifact evidence remains.
func TestOG05BoundaryScopesCompensationToCurrentSegment(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"r-og05-scope/boom/before_effect": 1})
	e, err := scheduler.Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.CreateRun("r-og05-scope", og05ChainDefinition()); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "r-og05-scope")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("status=%s, want compensated", state.Status)
	}
	if got := state.CommittedBoundaries; len(got) != 1 || got[0] != "gate" {
		t.Fatalf("committed boundaries=%v, want [gate]", got)
	}
	if got, want := state.CommittedSteps, []string{"gate", "prep"}; len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("committed steps=%v, want %v", got, want)
	}

	// Committed prefix resources are untouched.
	if got := og05ReadFile(t, root, "og05/prep.txt"); got != "prep-committed\n" {
		t.Fatalf("prep.txt=%q", got)
	}
	if got := og05ReadFile(t, root, "og05/gate.log"); got != "gate-committed\n" {
		t.Fatalf("gate.log=%q", got)
	}
	// Current segment's succeeded effect is compensated; the failing step never wrote.
	og05AssertAbsent(t, root, "og05/segment.txt")
	og05AssertAbsent(t, root, "og05/boom.txt")

	// Artifact evidence for the cross-boundary dependency chain is retained,
	// including the committed boundary and its predecessor.
	bindings, err := e.Bindings("r-og05-scope")
	if err != nil {
		t.Fatal(err)
	}
	boundSteps := map[string]bool{}
	for _, b := range bindings {
		boundSteps[b.StepID] = true
	}
	for _, stepID := range []string{"prep", "gate", "work"} {
		if !boundSteps[stepID] {
			t.Fatalf("binding evidence missing for %s; bindings=%+v", stepID, bindings)
		}
	}

	receipts, err := e.CompensationReceipts("r-og05-scope")
	if err != nil {
		t.Fatal(err)
	}
	if len(receipts) != 1 || receipts[0].StepID != "work" || receipts[0].Outcome != "deleted" {
		t.Fatalf("receipts=%+v, want single deleted compensation for work", receipts)
	}

	events, err := e.Events("r-og05-scope")
	if err != nil {
		t.Fatalf("journal chain invalid after run: %v", err)
	}
	var boundaryMarkers, boundaryCompEvents int
	var markerPayload struct {
		BoundaryStep   string            `json:"boundary_step"`
		CommittedSteps []string          `json:"committed_steps"`
		Attempts       map[string]string `json:"attempts"`
		Digests        map[string]string `json:"artifact_digests"`
	}
	for _, ev := range events {
		switch ev.Type {
		case scheduler.EventBoundaryCommitted:
			boundaryMarkers++
			if ev.StepID != "gate" {
				t.Fatalf("boundary marker step=%s", ev.StepID)
			}
			if err := json.Unmarshal(ev.Data, &markerPayload); err != nil {
				t.Fatal(err)
			}
		case "compensation_started", "compensation_completed":
			if ev.StepID == "prep" || ev.StepID == "gate" {
				boundaryCompEvents++
			}
		}
	}
	if boundaryMarkers != 1 {
		t.Fatalf("boundary markers=%d, want 1", boundaryMarkers)
	}
	if boundaryCompEvents != 0 {
		t.Fatalf("committed boundary steps were compensated: %d events", boundaryCompEvents)
	}
	if markerPayload.BoundaryStep != "gate" || len(markerPayload.CommittedSteps) != 2 {
		t.Fatalf("marker payload=%+v", markerPayload)
	}
	if markerPayload.Attempts["gate"] == "" || markerPayload.Digests["prep"] == "" {
		t.Fatalf("marker lacks cross-boundary evidence: %+v", markerPayload)
	}
}

// TestOG05BoundaryRecoversAmbiguousBoundaryThenScopesFailure exercises the
// crash window after the boundary effect but before its acknowledgement:
// Resume reconciles the effect, completes the boundary commit, and the later
// failure still compensates only the segment after the boundary.
func TestOG05BoundaryRecoversAmbiguousBoundaryThenScopesFailure(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{
		"r-og05-recover/gate/after_effect":  1,
		"r-og05-recover/boom/before_effect": 1,
	})
	e, err := scheduler.Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	runID := "r-og05-recover"
	if _, err := e.CreateRun(runID, og05ChainDefinition()); err != nil {
		t.Fatal(err)
	}
	first, err := e.Run(context.Background(), runID)
	if err != nil {
		t.Fatal(err)
	}
	if first.Steps["gate"].Status != model.StepRunning {
		t.Fatalf("gate status=%s, want ambiguous running", first.Steps["gate"].Status)
	}
	events, _ := e.Events(runID)
	for _, ev := range events {
		if ev.Type == scheduler.EventBoundaryCommitted {
			t.Fatalf("boundary marker must not exist before reconciliation: %+v", ev)
		}
	}

	state, err := e.Resume(context.Background(), runID)
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("resume status=%s, want compensated", state.Status)
	}
	if !og05Contains(state.CommittedBoundaries, "gate") {
		t.Fatalf("boundary not committed after resume: %v", state.CommittedBoundaries)
	}
	if got := og05ReadFile(t, root, "og05/prep.txt"); got != "prep-committed\n" {
		t.Fatalf("prep.txt=%q", got)
	}
	if got := og05ReadFile(t, root, "og05/gate.log"); got != "gate-committed\n" {
		t.Fatalf("gate.log=%q after recovery", got)
	}
	og05AssertAbsent(t, root, "og05/segment.txt")

	events, err = e.Events(runID)
	if err != nil {
		t.Fatalf("journal chain invalid after resume: %v", err)
	}
	markers := 0
	for _, ev := range events {
		if ev.Type == scheduler.EventBoundaryCommitted {
			markers++
		}
	}
	if markers != 1 {
		t.Fatalf("boundary markers=%d, want exactly one after recovery", markers)
	}
	receipts, err := e.CompensationReceipts(runID)
	if err != nil {
		t.Fatal(err)
	}
	if len(receipts) != 1 || receipts[0].StepID != "work" {
		t.Fatalf("receipts=%+v, want only work", receipts)
	}
}

// TestOG05TornBoundaryMarkerIsRepairedAndNotTreatedAsCommit simulates a crash
// while appending the boundary marker (partial JSON, no newline). Recovery must
// discard the fragment, replay the chain cleanly, re-run the commit protocol
// and finish the run without rolling back any effect.
func TestOG05TornBoundaryMarkerIsRepairedAndNotTreatedAsCommit(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"r-og05-torn/gate/after_effect": 1})
	e, err := scheduler.Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	runID := "r-og05-torn"
	if _, err := e.CreateRun(runID, og05ChainDefinition()); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Run(context.Background(), runID); err != nil {
		t.Fatal(err)
	}

	f, err := os.OpenFile(og05JournalPath(root, runID), os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"seq":7,"run_id":"r-og05-torn","type":"boundary_committed","step_id":"gate"`); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// A read of state must not mistake the torn fragment for a committed marker.
	before, err := e.State(runID)
	if err != nil {
		t.Fatalf("State with torn tail should project prefix: %v", err)
	}
	if og05Contains(before.CommittedBoundaries, "gate") {
		t.Fatalf("torn marker misjudged as committed: %v", before.CommittedBoundaries)
	}
	if before.Steps["gate"].Status != model.StepRunning {
		t.Fatalf("gate=%s, want running while its acknowledgement is missing", before.Steps["gate"].Status)
	}

	state, err := e.Resume(context.Background(), runID)
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s, want completed after repairing torn marker", state.Status)
	}
	events, err := e.Events(runID)
	if err != nil {
		t.Fatalf("replayed journal must be a valid chain after repair: %v", err)
	}
	markers := 0
	for _, ev := range events {
		if ev.Type == scheduler.EventBoundaryCommitted {
			markers++
		}
	}
	if markers != 1 {
		t.Fatalf("valid boundary markers=%d, want exactly one", markers)
	}
	for _, rel := range []string{"og05/prep.txt", "og05/gate.log", "og05/segment.txt", "og05/boom.txt"} {
		if _, err := os.Stat(filepath.Join(root, "artifacts", "resources", rel)); err != nil {
			t.Fatalf("recovered artifact %s missing: %v", rel, err)
		}
	}
}

// TestOG05MissingMarkerAfterSucceededBoundaryIsSwept verifies the recovery
// sweep: a boundary step fully succeeded in the journal but without a marker
// (crash between step_succeeded and the marker append) gets its marker
// re-persisted on resume, without re-executing the step or rolling back.
func TestOG05MissingMarkerAfterSucceededBoundaryIsSwept(t *testing.T) {
	root := t.TempDir()
	e, err := scheduler.Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	runID := "r-og05-sweep"
	def := model.Definition{ID: "og05-last-boundary", Version: 1, Steps: []model.StepSpec{
		{ID: "prep", Operation: model.Operation{Kind: "write_file", Path: "og05/sweep-prep.txt", Content: "prep\n"}},
		{ID: "gate", DependsOn: []string{"prep"}, CommitBoundary: true,
			Operation: model.Operation{Kind: "append_file", Path: "og05/sweep-gate.log", Content: "gate\n"}},
	}}
	if _, err := e.CreateRun(runID, def); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Run(context.Background(), runID); err != nil {
		t.Fatal(err)
	}

	// Simulate the crash window by removing the marker and terminal event lines.
	journalPath := og05JournalPath(root, runID)
	raw, err := os.ReadFile(journalPath)
	if err != nil {
		t.Fatal(err)
	}
	kept := make([]string, 0)
	for _, line := range strings.Split(string(raw), "\n") {
		if line == "" {
			continue
		}
		if strings.Contains(line, `"type":"boundary_committed"`) || strings.Contains(line, `"type":"run_completed"`) {
			continue
		}
		kept = append(kept, line)
	}
	if err := os.WriteFile(journalPath, []byte(strings.Join(kept, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	state, err := e.Resume(context.Background(), runID)
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s, want completed", state.Status)
	}
	if len(state.CommittedBoundaries) != 1 || state.CommittedBoundaries[0] != "gate" {
		t.Fatalf("committed boundaries=%v", state.CommittedBoundaries)
	}
	events, err := e.Events(runID)
	if err != nil {
		t.Fatal(err)
	}
	markers := 0
	for _, ev := range events {
		if ev.Type == scheduler.EventBoundaryCommitted {
			markers++
			if ev.AttemptID == "" {
				t.Fatal("boundary marker should link the boundary attempt")
			}
		}
	}
	if markers != 1 {
		t.Fatalf("markers=%d, want exactly one re-created marker", markers)
	}
	if got := og05ReadFile(t, root, "og05/sweep-gate.log"); got != "gate\n" {
		t.Fatalf("gate.log=%q", got)
	}
}

// TestOG05MultipleBoundariesCutAtNearestCommittedClosure checks nested
// boundaries: with durable markers on b and d, a failure after d compensates
// only the step produced inside the last segment (e).
func TestOG05MultipleBoundariesCutAtNearestCommittedClosure(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"r-og05-multi/f/before_effect": 1})
	e, err := scheduler.Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	def := model.Definition{ID: "og05-multi", Version: 1, Steps: []model.StepSpec{
		{ID: "a", Operation: model.Operation{Kind: "write_file", Path: "og05/m-a.txt", Content: "a"}},
		{ID: "b", DependsOn: []string{"a"}, CommitBoundary: true, Operation: model.Operation{Kind: "write_file", Path: "og05/m-b.txt", Content: "b"}},
		{ID: "c", DependsOn: []string{"b"}, Operation: model.Operation{Kind: "write_file", Path: "og05/m-c.txt", Content: "c"}},
		{ID: "d", DependsOn: []string{"c"}, CommitBoundary: true, Operation: model.Operation{Kind: "write_file", Path: "og05/m-d.txt", Content: "d"}},
		{ID: "e", DependsOn: []string{"d"}, Operation: model.Operation{Kind: "write_file", Path: "og05/m-e.txt", Content: "e"}},
		{ID: "f", DependsOn: []string{"e"}, Operation: model.Operation{Kind: "write_file", Path: "og05/m-f.txt", Content: "f"}},
	}}
	runID := "r-og05-multi"
	if _, err := e.CreateRun(runID, def); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), runID)
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("status=%s", state.Status)
	}
	if got, want := state.CommittedBoundaries, []string{"b", "d"}; len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("boundaries=%v want %v", got, want)
	}
	for _, rel := range []string{"og05/m-a.txt", "og05/m-b.txt", "og05/m-c.txt", "og05/m-d.txt"} {
		if _, err := os.Stat(filepath.Join(root, "artifacts", "resources", rel)); err != nil {
			t.Fatalf("committed artifact %s lost: %v", rel, err)
		}
	}
	og05AssertAbsent(t, root, "og05/m-e.txt")
	og05AssertAbsent(t, root, "og05/m-f.txt")
	receipts, err := e.CompensationReceipts(runID)
	if err != nil {
		t.Fatal(err)
	}
	if len(receipts) != 1 || receipts[0].StepID != "e" {
		t.Fatalf("receipts=%+v, want only e compensated", receipts)
	}
}
