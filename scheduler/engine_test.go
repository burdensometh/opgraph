package scheduler

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"opgraph/attempts"
	"opgraph/model"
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
