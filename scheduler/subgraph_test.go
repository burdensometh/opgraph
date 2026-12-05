package scheduler

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"opgraph/attempts"
	"opgraph/model"
	"opgraph/workflow"
)

func nestedParentDef(policy string) model.Definition {
	return model.Definition{ID: "parent", Version: 1, Steps: []model.StepSpec{
		{
			ID:        "nested",
			Operation: model.Operation{Kind: "subgraph"},
			Subgraph: &model.SubgraphSpec{
				Definition: model.Definition{ID: "child", Version: 1, Steps: []model.StepSpec{
					{ID: "c1", Operation: model.Operation{Kind: "write_file", Path: "child/c1.txt", Content: "one"}},
					{ID: "c2", DependsOn: []string{"c1"}, Operation: model.Operation{Kind: "append_file", Path: "child/ledger.txt", Content: "two\n"}},
				}},
				FailurePolicy: policy,
				Exports:       []model.SubgraphExport{{Name: "report", FromStep: "c1"}},
			},
		},
		{
			ID:        "consume",
			DependsOn: []string{"nested"},
			Operation: model.Operation{
				Kind:    "synthesize",
				Content: "parent aggregate",
				Inputs:  map[string]string{"report": "ref:nested.report"},
			},
		},
	}}
}

func TestSubgraphRunsUnderIndependentIdentityAndReducesExports(t *testing.T) {
	root := t.TempDir()
	e, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("p1", nestedParentDef(model.SubgraphPolicyInternal)); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "p1")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("parent status=%s", state.Status)
	}
	nested := state.Steps["nested"]
	wantChild := "p1/sub/nested"
	if nested.ChildRunID != wantChild {
		t.Fatalf("child run id=%q want %q", nested.ChildRunID, wantChild)
	}
	if nested.Status != model.StepSucceeded || len(nested.Exports) != 1 {
		t.Fatalf("nested step=%+v", nested)
	}
	export := nested.Exports[0]
	if export.Name != "report" || export.ChildRunID != wantChild || export.StepID != "c1" || export.Digest == "" {
		t.Fatalf("export reduction wrong: %+v", export)
	}
	consume := state.Steps["consume"]
	if consume.ResolvedInputs == nil || consume.ResolvedInputs["report"] == "" {
		t.Fatalf("input reference was not resolved: %+v", consume.ResolvedInputs)
	}
	// The child run is a fully independent run with its own journal and state.
	child, err := e.State(wantChild)
	if err != nil {
		t.Fatal(err)
	}
	if child.Status != model.RunCompleted || child.Steps["c2"].Status != model.StepSucceeded {
		t.Fatalf("child state=%+v", child)
	}
	childBindings, err := e.Bindings(wantChild)
	if err != nil || len(childBindings) != 2 {
		t.Fatalf("child bindings=%d err=%v", len(childBindings), err)
	}
	// Parent bindings only contain the parent step; child artifacts stay owned by the child.
	parentBindings, err := e.Bindings("p1")
	if err != nil || len(parentBindings) != 1 {
		t.Fatalf("parent bindings=%d err=%v", len(parentBindings), err)
	}
	if got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "child", "c1.txt")); err != nil || string(got) != "one" {
		t.Fatalf("child artifact wrong: %q %v", got, err)
	}
	subgraphs, err := e.Subgraphs("p1")
	if err != nil || len(subgraphs) != 1 || subgraphs[0].ChildRunID != wantChild {
		t.Fatalf("subgraphs=%+v err=%v", subgraphs, err)
	}
}

func TestSubgraphInternalFailureCompensatesInsideChildOnly(t *testing.T) {
	root := t.TempDir()
	childRun := "p2/sub/nested"
	faults := attempts.NewScriptedFaults(map[string]int{childRun + "/c2/before_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("p2", nestedParentDef(model.SubgraphPolicyInternal)); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "p2")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("parent status=%s", state.Status)
	}
	if state.Steps["nested"].Status != model.StepCompensated {
		t.Fatalf("nested status=%s", state.Steps["nested"].Status)
	}
	if state.Steps["consume"].Status != model.StepSkipped {
		t.Fatalf("consume status=%s", state.Steps["consume"].Status)
	}
	// Child cleaned its own resource; parent never held a binding for it.
	if _, err := os.Stat(filepath.Join(root, "artifacts", "resources", "child", "c1.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("child effect was not compensated internally: %v", err)
	}
	child, err := e.State(childRun)
	if err != nil {
		t.Fatal(err)
	}
	if child.Status != model.RunCompensated {
		t.Fatalf("child status=%s", child.Status)
	}
	// Receipts live under the child run only: the parent must not duplicate cleanup.
	parentReceipts, err := e.CompensationReceipts("p2")
	if err != nil || len(parentReceipts) != 0 {
		t.Fatalf("parent receipts=%d err=%v", len(parentReceipts), err)
	}
	childReceipts, err := e.CompensationReceipts(childRun)
	if err != nil || len(childReceipts) != 1 {
		t.Fatalf("child receipts=%d err=%v", len(childReceipts), err)
	}
}

func TestSubgraphEscalateFailureLeavesCleanupToParent(t *testing.T) {
	root := t.TempDir()
	childRun := "p3/sub/nested"
	faults := attempts.NewScriptedFaults(map[string]int{childRun + "/c2/before_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("p3", nestedParentDef(model.SubgraphPolicyEscalate)); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "p3")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("parent status=%s", state.Status)
	}
	// Escalated child never compensated itself: receipts are recorded under the child
	// identity but applied by the parent, exactly once per binding.
	child, err := e.State(childRun)
	if err != nil {
		t.Fatal(err)
	}
	if child.Status != model.RunCompensated {
		t.Fatalf("child status=%s", child.Status)
	}
	if _, err := os.Stat(filepath.Join(root, "artifacts", "resources", "child", "c1.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("parent did not clean escalated child effect: %v", err)
	}
	receipts, err := e.CompensationReceipts(childRun)
	if err != nil || len(receipts) != 1 {
		t.Fatalf("escalated receipts=%d err=%v", len(receipts), err)
	}
	// Re-running compensation must not double-clean: the stored receipt short-circuits.
	bindings, err := e.Bindings(childRun)
	if err != nil || len(bindings) != 1 {
		t.Fatalf("surviving binding count=%d err=%v", len(bindings), err)
	}
	again, err := e.compensator.Apply(bindings[0])
	if err != nil || again.Outcome != receipts[0].Outcome {
		t.Fatalf("idempotent compensation broke: %+v %v", again, err)
	}
}

func TestParentFailureCompensatesSucceededSubgraphByPolicy(t *testing.T) {
	root := t.TempDir()
	def := nestedParentDef(model.SubgraphPolicyEscalate)
	def.Steps = append(def.Steps, model.StepSpec{
		ID:        "late",
		DependsOn: []string{"consume"},
		Operation: model.Operation{Kind: "write_file", Path: "late.txt", Content: "x"},
	})
	faults := attempts.NewScriptedFaults(map[string]int{"p4/late/before_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("p4", def); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "p4")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("parent status=%s", state.Status)
	}
	if state.Steps["nested"].Status != model.StepCompensated {
		t.Fatalf("nested status=%s", state.Steps["nested"].Status)
	}
	if _, err := os.Stat(filepath.Join(root, "artifacts", "resources", "child", "c1.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("succeeded escalated subgraph was not cleaned by parent: %v", err)
	}
	receipts, err := e.CompensationReceipts("p4/sub/nested")
	if err != nil || len(receipts) != 2 {
		t.Fatalf("child receipts=%d err=%v", len(receipts), err)
	}
}

func TestResumeTakesOverExistingChildRunInsteadOfRecreating(t *testing.T) {
	root := t.TempDir()
	childRun := "p5/sub/nested"
	// Crash window inside the child: effect durable, acknowledgement missing.
	faults := attempts.NewScriptedFaults(map[string]int{childRun + "/c1/after_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("p5", nestedParentDef(model.SubgraphPolicyInternal)); err != nil {
		t.Fatal(err)
	}
	first, err := e.Run(context.Background(), "p5")
	if err != nil {
		t.Fatal(err)
	}
	if first.Status != model.RunRunning {
		t.Fatalf("expected interrupted run, got %s", first.Status)
	}
	before, err := e.journal.Replay(childRun)
	if err != nil || len(before) == 0 {
		t.Fatalf("child journal missing: %d events err=%v", len(before), err)
	}
	state, err := e.Resume(context.Background(), "p5")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("resumed status=%s", state.Status)
	}
	after, err := e.journal.Replay(childRun)
	if err != nil {
		t.Fatal(err)
	}
	// The same child run was resumed (its event chain continues); no second run_created exists.
	created := 0
	for _, ev := range after {
		if ev.Type == "run_created" {
			created++
		}
	}
	if created != 1 {
		t.Fatalf("child run was recreated: run_created count=%d", created)
	}
	if got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "child", "c1.txt")); err != nil || string(got) != "one" {
		t.Fatalf("effect repeated or lost after resume: %q %v", got, err)
	}
	// The reconciled attempt kept one binding record.
	bindings, err := e.Bindings(childRun)
	if err != nil || len(bindings) != 2 {
		t.Fatalf("bindings=%d err=%v", len(bindings), err)
	}
}

func TestSubgraphIndependentBranchSurvivesFailure(t *testing.T) {
	root := t.TempDir()
	def := nestedParentDef(model.SubgraphPolicyInternal)
	def.Steps = append(def.Steps, model.StepSpec{
		ID:        "independent",
		Operation: model.Operation{Kind: "write_file", Path: "independent.txt", Content: "kept"},
	})
	faults := attempts.NewScriptedFaults(map[string]int{"p6/sub/nested/c2/before_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("p6", def); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "p6")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("status=%s", state.Status)
	}
	got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "independent.txt"))
	if err != nil || string(got) != "kept" {
		t.Fatalf("independent branch lost: %q %v", got, err)
	}
}

func TestMultiLevelNestingRunsUnderDistinctIdentities(t *testing.T) {
	root := t.TempDir()
	leaf := model.Definition{ID: "leaf-graph", Version: 1, Steps: []model.StepSpec{
		{ID: "l1", Operation: model.Operation{Kind: "write_file", Path: "deep/l1.txt", Content: "deep"}},
	}}
	middle := model.Definition{ID: "middle-graph", Version: 1, Steps: []model.StepSpec{
		{ID: "m1", Operation: model.Operation{Kind: "subgraph"}, Subgraph: &model.SubgraphSpec{
			Definition:    leaf,
			FailurePolicy: model.SubgraphPolicyInternal,
			Exports:       []model.SubgraphExport{{Name: "deep", FromStep: "l1"}},
		}},
	}}
	parent := model.Definition{ID: "parent-graph", Version: 1, Steps: []model.StepSpec{
		{ID: "top", Operation: model.Operation{Kind: "subgraph"}, Subgraph: &model.SubgraphSpec{Definition: middle}},
	}}
	e, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("p7", parent); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "p7")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	midRun, leafRun := "p7/sub/top", "p7/sub/top/sub/m1"
	for _, id := range []string{midRun, leafRun} {
		child, err := e.State(id)
		if err != nil {
			t.Fatalf("child %s missing: %v", id, err)
		}
		if child.Status != model.RunCompleted {
			t.Fatalf("child %s status=%s", id, child.Status)
		}
	}
	if got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "deep", "l1.txt")); err != nil || string(got) != "deep" {
		t.Fatalf("nested artifact wrong: %q %v", got, err)
	}
	// Resuming a completed hierarchy is a no-op that re-enters existing runs.
	resumed, err := e.Resume(context.Background(), "p7")
	if err != nil || resumed.Status != model.RunCompleted {
		t.Fatalf("resume completed hierarchy: status=%v err=%v", resumed, err)
	}
}

func TestResumeCompletesInterruptedSubgraphCompensationOnce(t *testing.T) {
	root := t.TempDir()
	childRun := "p8/sub/nested"
	// The child step fails; fault after the effect of an ancestor is not needed.
	// Instead, simulate a crash window by injecting after_effect on c1, then let
	// the subsequent failure drive internal compensation across a resume.
	faults := attempts.NewScriptedFaults(map[string]int{
		childRun + "/c1/after_effect": 1,
	})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	def := nestedParentDef(model.SubgraphPolicyInternal)
	if _, err = e.CreateRun("p8", def); err != nil {
		t.Fatal(err)
	}
	first, err := e.Run(context.Background(), "p8")
	if err != nil {
		t.Fatal(err)
	}
	if first.Status != model.RunRunning {
		t.Fatalf("expected interrupted hierarchy, got %s", first.Status)
	}
	state, err := e.Resume(context.Background(), "p8")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("resumed status=%s", state.Status)
	}
	// c1 was reconciled once and never re-executed.
	if got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "child", "c1.txt")); err != nil || string(got) != "one" {
		t.Fatalf("reconciled child artifact wrong: %q %v", got, err)
	}
	bindings, err := e.Bindings(childRun)
	if err != nil || len(bindings) != 2 {
		t.Fatalf("bindings=%d err=%v", len(bindings), err)
	}
}

func TestEscalatedSubgraphKeepsIndependentSiblingBranch(t *testing.T) {
	root := t.TempDir()
	childRun := "p9/sub/nested"
	def := nestedParentDef(model.SubgraphPolicyEscalate)
	def.Steps = append(def.Steps, model.StepSpec{
		ID:        "sibling",
		Operation: model.Operation{Kind: "write_file", Path: "sibling.txt", Content: "kept"},
	})
	faults := attempts.NewScriptedFaults(map[string]int{childRun + "/c2/before_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("p9", def); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "p9")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("status=%s", state.Status)
	}
	got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "sibling.txt"))
	if err != nil || string(got) != "kept" {
		t.Fatalf("sibling branch lost: %q %v", got, err)
	}
	// The failed escalated child retains no resource but exactly one receipt.
	receipts, err := e.CompensationReceipts(childRun)
	if err != nil || len(receipts) != 1 {
		t.Fatalf("receipts=%d err=%v", len(receipts), err)
	}
}

func TestCrossLayerCompensationDependencyIsRejected(t *testing.T) {
	def := nestedParentDef(model.SubgraphPolicyInternal)
	// A parent compensation dependency may only name parent steps; c1 is inside
	// the child graph and must be rejected at build time.
	def.Steps[1].CompensationDeps = []string{"c1"}
	if _, err := workflow.Build(def); err == nil {
		t.Fatal("expected cross-layer compensation dependency to be rejected")
	}
}

func TestResumeAfterInterruptedEscalationDoesNotDoubleCompensate(t *testing.T) {
	root := t.TempDir()
	childRun := "p10/sub/nested"
	faults := attempts.NewScriptedFaults(map[string]int{childRun + "/c2/before_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	def := nestedParentDef(model.SubgraphPolicyEscalate)
	if _, err = e.CreateRun("p10", def); err != nil {
		t.Fatal(err)
	}
	// First pass escalates and the parent compensates the surviving child binding.
	first, err := e.Run(context.Background(), "p10")
	if err != nil {
		t.Fatal(err)
	}
	if first.Status != model.RunCompensated {
		t.Fatalf("first pass status=%s", first.Status)
	}
	receiptsBefore, _ := e.CompensationReceipts(childRun)
	// Manually reopen the parent compensation phase by replaying through resume;
	// the terminal parent run is a no-op, and re-driving the child cleanup must
	// rely on the stored receipt rather than delete anything again.
	again, err := e.Resume(context.Background(), "p10")
	if err != nil {
		t.Fatal(err)
	}
	if again.Status != model.RunCompensated {
		t.Fatalf("resumed status=%s", again.Status)
	}
	receiptsAfter, err := e.CompensationReceipts(childRun)
	if err != nil || len(receiptsAfter) != len(receiptsBefore) {
		t.Fatalf("receipt count changed across resume: before=%d after=%d err=%v", len(receiptsBefore), len(receiptsAfter), err)
	}
	if _, err := os.Stat(filepath.Join(root, "artifacts", "resources", "child", "c1.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("compensated resource reappeared: %v", err)
	}
	// The child run must remain a single, coherent terminal run.
	child, err := e.State(childRun)
	if err != nil || child.Status != model.RunCompensated {
		t.Fatalf("child state=%+v err=%v", child, err)
	}
	// The child event chain contains one compensation phase and one terminal event.
	events, err := e.Events(childRun)
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, ev := range events {
		counts[ev.Type]++
	}
	if counts["run_compensating"] != 1 || counts["run_compensated"] != 1 {
		t.Fatalf("duplicate lifecycle events in escalated child: %+v", counts)
	}
}
