package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"opgraph/attempts"
	"opgraph/model"
	"opgraph/recovery"
)

func demoDefinition() model.Definition {
	return model.Definition{ID: "demo", Version: 1, Steps: []model.StepSpec{
		{ID: "prepare", Operation: model.Operation{Kind: "write_file", Path: "prepared.txt", Content: "ready"}},
		{ID: "publish", DependsOn: []string{"prepare"}, Operation: model.Operation{Kind: "append_file", Path: "ledger.txt", Content: "published\n"}},
		{ID: "receipt", DependsOn: []string{"publish"}, Operation: model.Operation{Kind: "synthesize", Content: "receipt-1"}},
		{ID: "independent", Operation: model.Operation{Kind: "write_file", Path: "independent.txt", Content: "kept"}},
	}}
}

func TestEngineCompletesAndExposesArtifacts(t *testing.T) {
	root := t.TempDir()
	e, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("r1", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "r1")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	bindings, err := e.Bindings("r1")
	if err != nil || len(bindings) != 4 {
		t.Fatalf("bindings=%d err=%v", len(bindings), err)
	}
	if got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "prepared.txt")); err != nil || string(got) != "ready" {
		t.Fatalf("prepared=%q err=%v", got, err)
	}
}

func TestResumeReconcilesEffectWithoutRepeatingIt(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"r2/prepare/after_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("r2", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "r2")
	if err != nil {
		t.Fatal(err)
	}
	if state.Steps["prepare"].Status != model.StepRunning {
		t.Fatalf("expected ambiguous running state, got %s", state.Steps["prepare"].Status)
	}
	state, err = e.Resume(context.Background(), "r2")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "prepared.txt"))
	if err != nil || string(got) != "ready" {
		t.Fatalf("effect repeated or missing: %q %v", got, err)
	}
}

func TestFailureCompensatesAncestorsAndKeepsIndependentBranch(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"r3/publish/before_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("r3", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "r3")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("status=%s", state.Status)
	}
	_, err = os.Stat(filepath.Join(root, "artifacts", "resources", "prepared.txt"))
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ancestor effect was not removed: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "independent.txt"))
	if err != nil || string(got) != "kept" {
		t.Fatalf("independent branch lost: %q %v", got, err)
	}
}

// A fresh engine instance (new process) must take over a dangling effect by
// its stable attempt identity, never repeat it, and leave a linked
// effect_reconciled event as recovery evidence.
func TestResumeAcrossProcessesAdoptsDanglingEffectWithEvidence(t *testing.T) {
	root := t.TempDir()
	e, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("r4", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	const attemptID = "prepare-dangling-1"
	// Reproduce the crash window: the intent receipt is durable, the physical
	// file exists, but only step_started reached the journal.
	if _, err := e.journal.Append("r4", "run_started", "", "", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.journal.Append("r4", "step_started", "prepare", attemptID, nil); err != nil {
		t.Fatal(err)
	}
	storePath := filepath.Join(root, "artifacts", "resources", "prepared.txt")
	if err := os.MkdirAll(filepath.Dir(storePath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(storePath, []byte("ready"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := seedIntentReceipt(t, e, "r4", "prepare", attemptID, "write_file", "prepared.txt"); err != nil {
		t.Fatal(err)
	}

	// Reopen in a fresh engine instance, exactly like a process restart.
	e2, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	state, err := e2.Resume(context.Background(), "r4")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	if state.Steps["prepare"].AttemptID != attemptID {
		t.Fatalf("attempt identity changed: %s -> %s", attemptID, state.Steps["prepare"].AttemptID)
	}
	got, err := os.ReadFile(storePath)
	if err != nil || string(got) != "ready" {
		t.Fatalf("effect repeated or missing: %q %v", got, err)
	}
	events, err := e2.Events("r4")
	if err != nil {
		t.Fatal(err)
	}
	var reconciled *recovery.Event
	var applied int
	for i := range events {
		switch events[i].Type {
		case "effect_reconciled":
			reconciled = &events[i]
		case "effect_applied":
			applied++
		}
	}
	if reconciled == nil {
		t.Fatal("no effect_reconciled event records the takeover")
	}
	if reconciled.AttemptID != attemptID {
		t.Fatalf("reconciled event attempt=%s want %s", reconciled.AttemptID, attemptID)
	}
	var payload reconcileData
	if err := json.Unmarshal(reconciled.Data, &payload); err != nil {
		t.Fatalf("reconciled data is not a binding-with-note payload: %v", err)
	}
	note := payload.Recovery
	if note.AttemptID != attemptID || note.Outcome != attempts.OutcomeAdoptedDangling {
		t.Fatalf("recovery note does not link the original attempt: %+v", note)
	}
	if payload.Binding.AttemptID != attemptID || payload.Binding.Digest == "" {
		t.Fatalf("reconciled payload lost the adopted binding: %+v", payload.Binding)
	}
	if note.Reason == "" {
		t.Fatal("recovery note must explain why the dangling effect was adopted")
	}
	if applied != 3 { // publish, receipt, independent only; prepare was reconciled
		t.Fatalf("effect_applied count=%d, want 3", applied)
	}
}

// When the prior attempt truly never applied, recovery must execute the effect
// under a fresh attempt identity and link the old and new IDs in the journal.
func TestResumeReexecutesUnappliedAttemptUnderFreshIdentity(t *testing.T) {
	root := t.TempDir()
	e, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("r5", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	const closedID = "prepare-closed-1"
	// A terminal pre-effect failure: failed receipt, no resource, journal shows
	// step_started then step_failed while the run is still marked running.
	if _, err := e.journal.Append("r5", "run_started", "", "", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.journal.Append("r5", "step_started", "prepare", closedID, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.journal.Append("r5", "step_failed", "prepare", closedID, map[string]string{"error": "injected failure before effect"}); err != nil {
		t.Fatal(err)
	}
	if err := seedFailedReceipt(t, e, "r5", "prepare", closedID, "write_file", "prepared.txt"); err != nil {
		t.Fatal(err)
	}

	e2, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	state, err := e2.Resume(context.Background(), "r5")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	newID := state.Steps["prepare"].AttemptID
	if newID == closedID {
		t.Fatal("re-execution reused the closed attempt identity")
	}
	got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "prepared.txt"))
	if err != nil || string(got) != "ready" {
		t.Fatalf("effect missing after re-execution: %q %v", got, err)
	}
	events, _ := e2.Events("r5")
	var link map[string]string
	var starts int
	for _, ev := range events {
		if ev.Type == "step_started" && ev.StepID == "prepare" {
			starts++
			_ = json.Unmarshal(ev.Data, &link)
		}
	}
	if starts < 2 || link["replaced_attempt"] != closedID {
		t.Fatalf("fresh attempt not linked to %s: starts=%d link=%v", closedID, starts, link)
	}
}

// A damaged dangling effect must stop the affected branch in a manual,
// explainable state while an independent branch still completes.
func TestConflictingDanglingEffectParksBranchAndKeepsIndependentProgress(t *testing.T) {
	root := t.TempDir()
	e, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("r6", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	const attemptID = "prepare-conflict-1"
	if _, err := e.journal.Append("r6", "run_started", "", "", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.journal.Append("r6", "step_started", "prepare", attemptID, nil); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(root, "artifacts", "resources", "prepared.txt")
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		t.Fatal(err)
	}
	// A foreign writer left content that does not match this attempt's intent.
	if err := os.WriteFile(target, []byte("foreign overwrite"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := seedIntentReceipt(t, e, "r6", "prepare", attemptID, "write_file", "prepared.txt"); err != nil {
		t.Fatal(err)
	}

	e2, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	state, err := e2.Resume(context.Background(), "r6")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunManual {
		t.Fatalf("run status=%s, want manual_resolution", state.Status)
	}
	if state.Steps["prepare"].Status != model.StepManual {
		t.Fatalf("prepare status=%s", state.Steps["prepare"].Status)
	}
	if state.Steps["independent"].Status != model.StepSucceeded {
		t.Fatalf("independent branch status=%s, want succeeded", state.Steps["independent"].Status)
	}
	if state.Steps["publish"].Status != model.StepSkipped {
		t.Fatalf("dependent branch status=%s, want skipped", state.Steps["publish"].Status)
	}
	// The conflicting resource is retained, not deleted or overwritten.
	got, err := os.ReadFile(target)
	if err != nil || string(got) != "foreign overwrite" {
		t.Fatalf("conflicting resource altered: %q %v", got, err)
	}
	events, _ := e2.Events("r6")
	var foundManual bool
	for _, ev := range events {
		if ev.Type == "step_manual_intervention" && ev.StepID == "prepare" {
			foundManual = true
		}
	}
	if !foundManual {
		t.Fatal("no step_manual_intervention evidence event")
	}

	// After a human restores the intended content, another resume adjudicates
	// the same stable attempt again and drives the run to completion.
	if err := os.WriteFile(target, []byte("ready"), 0o644); err != nil {
		t.Fatal(err)
	}
	e3, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	state, err = e3.Resume(context.Background(), "r6")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status after repair=%s, want completed", state.Status)
	}
	if state.Steps["prepare"].AttemptID != attemptID {
		t.Fatalf("recovered attempt identity changed: %s", state.Steps["prepare"].AttemptID)
	}
}

func seedIntentReceipt(t *testing.T, e *Engine, runID, stepID, attemptID, opKind, opPath string) error {
	t.Helper()
	spec, ok := func() (model.StepSpec, bool) {
		g, _, err := e.loadGraph(runID)
		if err != nil {
			return model.StepSpec{}, false
		}
		return g.Step(stepID)
	}()
	if !ok {
		t.Fatalf("step %s not found", stepID)
	}
	record := model.AttemptRecord{ID: attemptID, RunID: runID, StepID: stepID, Phase: model.PhaseIntent, Status: model.StepRunning, OpKind: opKind, OpPath: opPath, Fingerprint: attempts.Fingerprint(spec.Operation), StartedAt: time.Now().UTC()}
	return e.executor.SaveReceipt(record)
}

func seedFailedReceipt(t *testing.T, e *Engine, runID, stepID, attemptID, opKind, opPath string) error {
	t.Helper()
	spec, ok := func() (model.StepSpec, bool) {
		g, _, err := e.loadGraph(runID)
		if err != nil {
			return model.StepSpec{}, false
		}
		return g.Step(stepID)
	}()
	if !ok {
		t.Fatalf("step %s not found", stepID)
	}
	record := model.AttemptRecord{ID: attemptID, RunID: runID, StepID: stepID, Phase: model.PhaseFailed, Status: model.StepFailed, OpKind: opKind, OpPath: opPath, Fingerprint: attempts.Fingerprint(spec.Operation), Error: "injected failure before effect", StartedAt: time.Now().UTC(), EndedAt: time.Now().UTC()}
	return e.executor.SaveReceipt(record)
}
