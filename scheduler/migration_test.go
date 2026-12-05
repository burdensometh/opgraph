package scheduler

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"opgraph/attempts"
	"opgraph/model"
	"opgraph/recovery"
	"opgraph/workflow"
)

func v2RenameDefinition() model.Definition {
	return model.Definition{ID: "demo", Version: 2, Steps: []model.StepSpec{
		{ID: "prep", Operation: model.Operation{Kind: "write_file", Path: "prepared.txt", Content: "ready"}},
		{ID: "ship", DependsOn: []string{"prep"}, Operation: model.Operation{Kind: "append_file", Path: "ledger.txt", Content: "published\n"}},
		{ID: "receipt", DependsOn: []string{"ship"}, Operation: model.Operation{Kind: "synthesize", Content: "receipt-1"}},
		{ID: "independent", Operation: model.Operation{Kind: "write_file", Path: "independent.txt", Content: "kept"}},
	}}
}

func renameMap() model.RevisionMap {
	return model.RevisionMap{FromVersion: 1, ToVersion: 2, Steps: map[string]string{"prepare": "prep", "publish": "ship"}}
}

func TestMigrationCompatibleRenameProjectsHistoryOntoNewDefinition(t *testing.T) {
	root := t.TempDir()
	// Stop after prepare's effect is durable but before the scheduler
	// acknowledges it, so the run is genuinely in flight when migrated.
	faults := attempts.NewScriptedFaults(map[string]int{"m1/prepare/after_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("m1", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	if _, err = e.Run(context.Background(), "m1"); err != nil {
		t.Fatal(err)
	}
	state, err := e.MigrateRun("m1", v2RenameDefinition(), renameMap())
	if err != nil {
		t.Fatal(err)
	}
	if state.DefinitionVersion != 2 || state.DefinitionID != "demo" {
		t.Fatalf("active revision not updated: %+v", state)
	}
	if _, ok := state.Steps["prep"]; !ok {
		t.Fatalf("renamed step missing from projected state: %v", state.Steps)
	}
	if _, ok := state.Steps["prepare"]; ok {
		t.Fatalf("old step id still projected: %v", state.Steps)
	}
	if state.Steps["prep"].Status != model.StepRunning {
		t.Fatalf("renamed step lost its running status: %s", state.Steps["prep"].Status)
	}
	// Resume reconciles the pre-migration effect under the new definition and
	// drives every remaining step to completion.
	state, err = e.Resume(context.Background(), "m1")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	if state.DefinitionVersion != 2 {
		t.Fatalf("completed under revision %d", state.DefinitionVersion)
	}
}

func TestMigrationContinuesInFlightRunWithRenamedPendingStep(t *testing.T) {
	// Interrupt after the first effect is durable but unacknowledged, so the
	// run is in flight with exactly one step holding a binding.
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"m3/prepare/after_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("m3", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	if _, err = e.Run(context.Background(), "m3"); err != nil {
		t.Fatal(err)
	}
	migrated, err := e.MigrateRun("m3", v2RenameDefinition(), renameMap())
	if err != nil {
		t.Fatal(err)
	}
	if migrated.Steps["prep"].Status != model.StepRunning {
		t.Fatalf("running state did not carry across rename: %s", migrated.Steps["prep"].Status)
	}
	if migrated.Steps["prep"].AttemptID == "" {
		t.Fatal("attempt identity lost across rename")
	}
	// Resume must reconcile the existing effect, not repeat it, then finish.
	state, err := e.Resume(context.Background(), "m3")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	if state.DefinitionVersion != 2 {
		t.Fatalf("completed under old revision: %d", state.DefinitionVersion)
	}
	got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "prepared.txt"))
	if err != nil || string(got) != "ready" {
		t.Fatalf("effect repeated or missing: %q %v", got, err)
	}
}

func TestMigrationRejectsOperationChangeAfterEffect(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"m4/prepare/after_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("m4", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	if _, err = e.Run(context.Background(), "m4"); err != nil {
		t.Fatal(err)
	}
	bad := v2RenameDefinition()
	bad.Steps[0].Operation.Content = "tampered"
	_, err = e.MigrateRun("m4", bad, renameMap())
	var incompatible *workflow.IncompatibleRevision
	if !errors.As(err, &incompatible) {
		t.Fatalf("expected incompatibility rejection, got %v", err)
	}
	// The run must stay on its original revision with original events intact.
	state, err := e.State("m4")
	if err != nil {
		t.Fatal(err)
	}
	if state.DefinitionVersion != 1 {
		t.Fatalf("rejected migration changed active revision to %d", state.DefinitionVersion)
	}
	events, err := e.Events("m4")
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if event.Type == "definition_migrated" {
			t.Fatal("migration event appended despite rejection")
		}
	}
}

func TestMigrationRejectsDependencyChangeAfterEffect(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"m5/publish/after_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("m5", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	if _, err = e.Run(context.Background(), "m5"); err != nil {
		t.Fatal(err)
	}
	// ship gains an extra dependency on receipt (with receipt moved off ship so
	// the new graph itself stays valid).
	bad := model.Definition{ID: "demo", Version: 2, Steps: []model.StepSpec{
		{ID: "prep", Operation: model.Operation{Kind: "write_file", Path: "prepared.txt", Content: "ready"}},
		{ID: "ship", DependsOn: []string{"prep", "receipt"}, Operation: model.Operation{Kind: "append_file", Path: "ledger.txt", Content: "published\n"}},
		{ID: "receipt", DependsOn: []string{"prep"}, Operation: model.Operation{Kind: "synthesize", Content: "receipt-1"}},
		{ID: "independent", Operation: model.Operation{Kind: "write_file", Path: "independent.txt", Content: "kept"}},
	}}
	_, err = e.MigrateRun("m5", bad, renameMap())
	var incompatible *workflow.IncompatibleRevision
	if !errors.As(err, &incompatible) {
		t.Fatalf("expected dependency incompatibility, got %v", err)
	}
}

func TestMigrationIdempotentAcrossRetriesAndNeverRebindsArtifacts(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"m6/prepare/after_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("m6", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	if _, err = e.Run(context.Background(), "m6"); err != nil {
		t.Fatal(err)
	}
	bindingsBefore, err := e.Bindings("m6")
	if err != nil {
		t.Fatal(err)
	}
	// The after-effect fault stops the run after at least one durable effect.
	if len(bindingsBefore) == 0 {
		t.Fatal("expected durable bindings before migration, got none")
	}
	if _, err = e.MigrateRun("m6", v2RenameDefinition(), renameMap()); err != nil {
		t.Fatal(err)
	}
	// Retry the exact migration: no second event, no state change.
	state, err := e.MigrateRun("m6", v2RenameDefinition(), renameMap())
	if err != nil {
		t.Fatalf("retry failed: %v", err)
	}
	events, err := e.Events("m6")
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, event := range events {
		if event.Type == "definition_migrated" {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("migration event count=%d, want 1", count)
	}
	bindingsAfter, err := e.Bindings("m6")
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
	// The projected step uses the new name; its in-flight attempt identity is
	// preserved so resume can reconcile the effect without repeating it.
	if state.Steps["prep"].AttemptID == "" {
		t.Fatalf("attempt identity not preserved across rename: %+v", state.Steps["prep"])
	}
	// The durable artifact binding still names the original step identity;
	// migration never rewrites ownership records.
	for _, binding := range bindingsAfter {
		if binding.StepID == "prep" {
			t.Fatalf("artifact binding was rebound to the renamed step: %+v", binding)
		}
	}
	var foundOriginal bool
	for _, binding := range bindingsAfter {
		if binding.StepID == "prepare" {
			foundOriginal = true
		}
	}
	if !foundOriginal {
		t.Fatal("original-step artifact binding disappeared after migration")
	}
	// And the run still completes, reconciling the effect under its new name.
	final, err := e.Resume(context.Background(), "m6")
	if err != nil {
		t.Fatal(err)
	}
	if final.Status != model.RunCompleted {
		t.Fatalf("status=%s", final.Status)
	}
}

func TestMigrationSnapshotsAndTraceAreDurable(t *testing.T) {
	root := t.TempDir()
	e, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("m7", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	if _, err = e.MigrateRun("m7", v2RenameDefinition(), renameMap()); err != nil {
		t.Fatal(err)
	}
	trace, err := e.DefinitionTrace("m7")
	if err != nil {
		t.Fatal(err)
	}
	if len(trace) != 2 || trace[0].Version != 1 || trace[1].Version != 2 {
		t.Fatalf("trace=%+v", trace)
	}
	// Baseline snapshot file must remain untouched on disk.
	base, err := os.ReadFile(filepath.Join(root, "state", "runs", "m7", "definition.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(base), `"version": 1`) {
		t.Fatalf("baseline snapshot changed: %s", base)
	}
	if _, err := os.Stat(filepath.Join(root, "state", "runs", "m7", "definition.v2.json")); err != nil {
		t.Fatalf("v2 snapshot missing: %v", err)
	}
}

func TestMigrationRejectedOnTerminalRun(t *testing.T) {
	root := t.TempDir()
	e, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("m8", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	if _, err = e.Run(context.Background(), "m8"); err != nil {
		t.Fatal(err)
	}
	if _, err = e.MigrateRun("m8", v2RenameDefinition(), renameMap()); !errors.Is(err, ErrRunTerminal) {
		t.Fatalf("expected ErrRunTerminal, got %v", err)
	}
	events, err := e.Events("m8")
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if event.Type == "definition_migrated" {
			t.Fatal("terminal run must not accept migration events")
		}
	}
}

func TestMultiHopMigrationKeepsOriginalEventsReadable(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"m9/prepare/after_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("m9", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	if _, err = e.Run(context.Background(), "m9"); err != nil {
		t.Fatal(err)
	}
	if _, err = e.MigrateRun("m9", v2RenameDefinition(), renameMap()); err != nil {
		t.Fatal(err)
	}
	// v3 renames prep -> preparation again.
	v3 := v2RenameDefinition()
	v3.Version = 3
	v3.Steps[0].ID = "preparation"
	v3.Steps[1].DependsOn = []string{"preparation"}
	_, err = e.MigrateRun("m9", v3, model.RevisionMap{FromVersion: 2, ToVersion: 3, Steps: map[string]string{"prep": "preparation"}})
	if err != nil {
		t.Fatal(err)
	}
	state, err := e.Resume(context.Background(), "m9")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	if state.Steps["preparation"].Status != model.StepSucceeded {
		t.Fatalf("double-renamed step not reconciled: %v", state.Steps)
	}
	// Original events still carry the v1 step id.
	events, err := e.Events("m9")
	if err != nil {
		t.Fatal(err)
	}
	foundOriginal := false
	for _, event := range events {
		if event.StepID == "prepare" {
			foundOriginal = true
		}
	}
	if !foundOriginal {
		t.Fatal("historical events were rewritten instead of aliased")
	}
}

func TestMultiHopMigrationRejectsContractChangeOnOriginalEffect(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"m10/prepare/after_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("m10", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	if _, err = e.Run(context.Background(), "m10"); err != nil {
		t.Fatal(err)
	}
	if _, err = e.MigrateRun("m10", v2RenameDefinition(), renameMap()); err != nil {
		t.Fatal(err)
	}
	// v3 renames prep -> preparation but also changes its operation content.
	// The effect was produced under v1, so the second hop must still reject it.
	v3 := v2RenameDefinition()
	v3.Version = 3
	v3.Steps[0].ID = "preparation"
	v3.Steps[0].Operation.Content = "tampered-after-two-hops"
	v3.Steps[1].DependsOn = []string{"preparation"}
	_, err = e.MigrateRun("m10", v3, model.RevisionMap{FromVersion: 2, ToVersion: 3, Steps: map[string]string{"prep": "preparation"}})
	var incompatible *workflow.IncompatibleRevision
	if !errors.As(err, &incompatible) {
		t.Fatalf("expected second-hop incompatibility, got %v", err)
	}
	// Run remains on v2 with the v2 alias intact.
	state, err := e.State("m10")
	if err != nil {
		t.Fatal(err)
	}
	if state.DefinitionVersion != 2 {
		t.Fatalf("rejected second hop changed revision to %d", state.DefinitionVersion)
	}
}

// controllableFaults lets a test switch fault points on after a migration,
// when the executing step already carries its new (renamed) id.
type controllableFaults struct {
	mu   sync.Mutex
	plan map[string]int
}

func (c *controllableFaults) Check(runID, stepID string, point attempts.FaultPoint) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := runID + "/" + stepID + "/" + string(point)
	if c.plan[key] <= 0 {
		return nil
	}
	c.plan[key]--
	if point == attempts.BeforeEffect {
		return attempts.ErrInjectedBeforeEffect
	}
	return attempts.ErrInjectedAfterEffect
}

func TestFailureAfterMigrationCompensatesOriginalBindings(t *testing.T) {
	root := t.TempDir()
	faults := &controllableFaults{plan: map[string]int{"m11/prepare/after_effect": 1}}
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("m11", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	if _, err = e.Run(context.Background(), "m11"); err != nil {
		t.Fatal(err)
	}
	if _, err = e.MigrateRun("m11", v2RenameDefinition(), renameMap()); err != nil {
		t.Fatal(err)
	}
	// Arm the ship failure before the first post-migration resume. The resume
	// first reconciles prep under its renamed identity, then reaches ship which
	// fails before its effect and triggers compensation of the ancestor closure.
	faults.mu.Lock()
	faults.plan["m11/ship/before_effect"] = 1
	faults.mu.Unlock()
	state, err := e.Resume(context.Background(), "m11")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("status=%s", state.Status)
	}
	if state.Steps["prep"].Status != model.StepCompensated {
		t.Fatalf("prep status=%s, want compensated", state.Steps["prep"].Status)
	}
	// The prepare effect, compensated through its original binding, is removed.
	if _, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "prepared.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ancestor effect not compensated: %v", err)
	}
	// The independent branch survives.
	got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "independent.txt"))
	if err != nil || string(got) != "kept" {
		t.Fatalf("independent branch lost: %q %v", got, err)
	}
}

func TestMigrationAllowsPendingStepsToBeRemovedAndAdded(t *testing.T) {
	root := t.TempDir()
	// Stop after prepare's effect; publish and receipt never ran.
	faults := attempts.NewScriptedFaults(map[string]int{"m12/prepare/after_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("m12", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	if _, err = e.Run(context.Background(), "m12"); err != nil {
		t.Fatal(err)
	}
	// v2: prepare -> prep, drop the never-run receipt, and add a brand new step.
	v2 := model.Definition{ID: "demo", Version: 2, Steps: []model.StepSpec{
		{ID: "prep", Operation: model.Operation{Kind: "write_file", Path: "prepared.txt", Content: "ready"}},
		{ID: "ship", DependsOn: []string{"prep"}, Operation: model.Operation{Kind: "append_file", Path: "ledger.txt", Content: "published\n"}},
		{ID: "new-extra", DependsOn: []string{"ship"}, Operation: model.Operation{Kind: "synthesize", Content: "extra"}},
		{ID: "independent", Operation: model.Operation{Kind: "write_file", Path: "independent.txt", Content: "kept"}},
	}}
	rev := model.RevisionMap{FromVersion: 1, ToVersion: 2, Steps: map[string]string{"prepare": "prep", "publish": "ship", "receipt": ""}}
	state, err := e.MigrateRun("m12", v2, rev)
	if err != nil {
		t.Fatalf("pending-step removal/addition rejected: %v", err)
	}
	if _, ok := state.Steps["receipt"]; ok {
		t.Fatal("removed pending step still projected")
	}
	if _, ok := state.Steps["new-extra"]; !ok {
		t.Fatal("new step missing from projected graph")
	}
	// The run completes, executing the added step under the new revision.
	final, err := e.Resume(context.Background(), "m12")
	if err != nil {
		t.Fatal(err)
	}
	if final.Status != model.RunCompleted {
		t.Fatalf("status=%s", final.Status)
	}
	if final.Steps["new-extra"].Status != model.StepSucceeded {
		t.Fatalf("added step did not run: %s", final.Steps["new-extra"].Status)
	}
}

func TestDefinitionRegistryPublishesAndRejectsConflictingVersions(t *testing.T) {
	root := t.TempDir()
	e, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	def := demoDefinition()
	if _, err = e.PublishDefinition(def); err != nil {
		t.Fatal(err)
	}
	// Same payload is idempotent.
	if _, err = e.PublishDefinition(def); err != nil {
		t.Fatalf("republish should be idempotent: %v", err)
	}
	conflict := def
	conflict.Steps[0].Operation.Content = "changed"
	if _, err = e.PublishDefinition(conflict); !errors.Is(err, recovery.ErrDefinitionVersionExists) {
		t.Fatalf("expected version conflict, got %v", err)
	}
	versions, err := e.DefinitionVersions("demo")
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 1 || versions[0] != 1 {
		t.Fatalf("versions=%v", versions)
	}
	loaded, err := e.DefinitionRevision("demo", 1)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.ID != "demo" {
		t.Fatalf("loaded=%+v", loaded)
	}
}
