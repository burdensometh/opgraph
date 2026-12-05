package scheduler

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"opgraph/model"
	"opgraph/workflow"
)

// og02InterruptedDef is the shared-ledger chain used by the white-box
// interrupted-compensation recovery test.
func og02InterruptedDef() model.Definition {
	return model.Definition{ID: "og02-interrupted", Version: 1, Steps: []model.StepSpec{
		{ID: "og-base", Operation: model.Operation{Kind: "write_file", Path: "og-ledger.txt", Content: "base\n"}},
		{ID: "og-append", DependsOn: []string{"og-base"}, Operation: model.Operation{Kind: "append_file", Path: "og-ledger.txt", Content: "appended\n"}},
		{ID: "og-fail", DependsOn: []string{"og-append"}, Operation: model.Operation{Kind: "write_file", Path: "og-fail.txt", Content: "x"}},
	}}
}

func TestOG02ReconcileInterruptedCompensation(t *testing.T) {
	root := t.TempDir()
	e, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	def := og02InterruptedDef()
	g, err := workflow.Build(def)
	if err != nil {
		t.Fatal(err)
	}
	const runID = "og-rc"
	if _, err := e.CreateRun(runID, def); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	bBase, err := e.executor.Execute(ctx, runID, def.Steps[0], "og-att-base")
	if err != nil {
		t.Fatal(err)
	}
	bAppend, err := e.executor.Execute(ctx, runID, def.Steps[1], "og-att-append")
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range []struct {
		typ, step, att string
		data           any
	}{
		{"step_started", "og-base", "og-att-base", nil},
		{"effect_applied", "og-base", "og-att-base", bBase},
		{"step_succeeded", "og-base", "og-att-base", nil},
		{"step_started", "og-append", "og-att-append", nil},
		{"effect_applied", "og-append", "og-att-append", bAppend},
		{"step_succeeded", "og-append", "og-att-append", nil},
		{"compensation_started", "og-append", "og-att-append", nil},
	} {
		if _, err := e.journal.Append(runID, rec.typ, rec.step, rec.att, rec.data); err != nil {
			t.Fatalf("append %s: %v", rec.typ, err)
		}
	}
	// First redemption of og-append already happened (receipt + truncate).
	if _, err := e.compensator.Apply(bAppend); err != nil {
		t.Fatal(err)
	}

	state, err := e.State(runID)
	if err != nil {
		t.Fatal(err)
	}
	if state.Steps["og-append"].Status != model.StepCompensating {
		t.Fatalf("setup status=%s want compensating", state.Steps["og-append"].Status)
	}

	state, manual, err := e.reconcileCompensation(runID, g, state, "og-fail")
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if manual {
		t.Fatal("unexpected manual resolution")
	}
	if state.Steps["og-append"].Status != model.StepCompensated || state.Steps["og-base"].Status != model.StepCompensated {
		t.Fatalf("post-reconcile: append=%s base=%s", state.Steps["og-append"].Status, state.Steps["og-base"].Status)
	}

	events, err := e.journal.Replay(runID)
	if err != nil {
		t.Fatal(err)
	}
	var completed, started []string
	for _, ev := range events {
		switch ev.Type {
		case "compensation_completed":
			completed = append(completed, ev.StepID)
		case "compensation_started":
			started = append(started, ev.StepID)
		}
	}
	if len(completed) != 2 || completed[0] != "og-append" || completed[1] != "og-base" {
		t.Fatalf("completed order=%v want [og-append og-base]", completed)
	}
	if len(started) != 2 || started[0] != "og-append" || started[1] != "og-base" {
		t.Fatalf("started order=%v want each once [og-append og-base]", started)
	}
	receipts, err := e.CompensationReceipts(runID)
	if err != nil {
		t.Fatal(err)
	}
	if len(receipts) != 2 {
		t.Fatalf("receipts=%d want 2", len(receipts))
	}
	if _, err := os.Stat(filepath.Join(root, "artifacts", "resources", "og-ledger.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ledger should be gone: %v", err)
	}

	before := len(events)
	state2, manual2, err := e.reconcileCompensation(runID, g, state, "og-fail")
	if err != nil || manual2 {
		t.Fatalf("second reconcile err=%v manual=%v", err, manual2)
	}
	events2, _ := e.journal.Replay(runID)
	if len(events2) != before {
		t.Fatalf("second reconcile appended %d events", len(events2)-before)
	}
	if state2.Steps["og-base"].Status != model.StepCompensated {
		t.Fatalf("unexpected status %s", state2.Steps["og-base"].Status)
	}
}
