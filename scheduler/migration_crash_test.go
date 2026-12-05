package scheduler

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"opgraph/attempts"
	"opgraph/model"
	"opgraph/workflow"
)

// TestInterruptedMigrationResumesWithoutRewritingEvents simulates the exact
// crash window: the v2 snapshot is durable, but the definition_migrated event
// was never appended. Recovery must treat the run as still on v1, allow the
// migration to be retried exactly once, and then continue without touching any
// historical event or artifact binding.
func TestInterruptedMigrationResumesWithoutRewritingEvents(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"crash/prepare/after_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("crash", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	if _, err = e.Run(context.Background(), "crash"); err != nil {
		t.Fatal(err)
	}
	eventsBefore, err := e.Events("crash")
	if err != nil {
		t.Fatal(err)
	}
	bindingsBefore, err := e.Bindings("crash")
	if err != nil {
		t.Fatal(err)
	}

	// Simulate the crash window: write only the v2 snapshot file.
	v2 := v2RenameDefinition()
	snapshot, _, err := workflow.Snapshot(v2)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.journal.SaveDefinitionVersion("crash", 2, snapshot); err != nil {
		t.Fatal(err)
	}

	// The run still projects onto v1 because no migration event exists.
	state, err := e.State("crash")
	if err != nil {
		t.Fatal(err)
	}
	if state.DefinitionVersion != 1 {
		t.Fatalf("orphan snapshot changed active revision to %d", state.DefinitionVersion)
	}

	// Retrying the migration appends the event exactly once.
	if _, err = e.MigrateRun("crash", v2, renameMap()); err != nil {
		t.Fatal(err)
	}
	if _, err = e.MigrateRun("crash", v2, renameMap()); err != nil {
		t.Fatalf("migration retry must be idempotent: %v", err)
	}
	eventsAfter, err := e.Events("crash")
	if err != nil {
		t.Fatal(err)
	}
	migrations := 0
	for _, event := range eventsAfter {
		if event.Type == "definition_migrated" {
			migrations++
		}
	}
	if migrations != 1 {
		t.Fatalf("migration event count=%d, want 1", migrations)
	}
	// Every pre-crash event is byte-for-byte unchanged (same seq, hash chain).
	if len(eventsAfter) < len(eventsBefore) {
		t.Fatal("historical events disappeared after interrupted migration")
	}
	for i := range eventsBefore {
		if eventsBefore[i].Hash != eventsAfter[i].Hash || eventsBefore[i].Seq != eventsAfter[i].Seq {
			t.Fatalf("historical event %d was rewritten", i)
		}
		if eventsBefore[i].StepID != eventsAfter[i].StepID {
			t.Fatalf("historical event %d step id rewritten", i)
		}
	}
	// Artifact bindings remain untouched.
	bindingsAfter, err := e.Bindings("crash")
	if err != nil {
		t.Fatal(err)
	}
	if len(bindingsAfter) != len(bindingsBefore) {
		t.Fatalf("binding count changed: before=%d after=%d", len(bindingsBefore), len(bindingsAfter))
	}
	for i := range bindingsBefore {
		if bindingsBefore[i] != bindingsAfter[i] {
			t.Fatalf("binding rewritten:\nbefore=%+v\nafter =%+v", bindingsBefore[i], bindingsAfter[i])
		}
	}

	// Resume reconciles the in-flight effect under the new revision and finishes.
	final, err := e.Resume(context.Background(), "crash")
	if err != nil {
		t.Fatal(err)
	}
	if final.Status != model.RunCompleted {
		t.Fatalf("status=%s", final.Status)
	}
	if final.DefinitionVersion != 2 {
		t.Fatalf("completed under revision %d", final.DefinitionVersion)
	}
	got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "prepared.txt"))
	if err != nil || string(got) != "ready" {
		t.Fatalf("effect repeated or missing: %q %v", got, err)
	}
}
