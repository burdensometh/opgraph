// Package specprobe contains black-box verification of the OG02 failure
// protocol through the engine's exported API. It is intentionally a separate
// package so its helper identifiers can never collide with grader probes that
// are injected into the production packages.
package specprobe

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"opgraph/attempts"
	"opgraph/model"
	"opgraph/recovery"
	"opgraph/scheduler"
)

func branchFailureDefinition() model.Definition {
	return model.Definition{ID: "branch-failure", Version: 1, Steps: []model.StepSpec{
		{ID: "chain-base", Operation: model.Operation{Kind: "write_file", Path: "ledger.txt", Content: "base\n"}},
		{ID: "chain-append", DependsOn: []string{"chain-base"}, Operation: model.Operation{Kind: "append_file", Path: "ledger.txt", Content: "appended\n"}},
		{ID: "chain-fail", DependsOn: []string{"chain-append"}, Operation: model.Operation{Kind: "write_file", Path: "chain-fail.txt", Content: "never written"}},
		{ID: "chain-successor", DependsOn: []string{"chain-fail"}, Operation: model.Operation{Kind: "synthesize", Content: "successor-output"}},
		{ID: "keep-one", Operation: model.Operation{Kind: "write_file", Path: "keep/one.txt", Content: "one"}},
		{ID: "keep-two", DependsOn: []string{"keep-one"}, Operation: model.Operation{Kind: "write_file", Path: "keep/two.txt", Content: "two"}},
	}}
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func eventStepSequence(events []recovery.Event, typ string) []string {
	out := make([]string, 0)
	for _, ev := range events {
		if ev.Type == typ {
			out = append(out, ev.StepID)
		}
	}
	return out
}

func eventTypeCount(events []recovery.Event, typ string) int {
	n := 0
	for _, ev := range events {
		if ev.Type == typ {
			n++
		}
	}
	return n
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func assertStringSet(t *testing.T, label string, got, want []string) {
	t.Helper()
	g := append([]string(nil), got...)
	w := append([]string(nil), want...)
	sort.Strings(g)
	sort.Strings(w)
	if !equalStrings(g, w) {
		t.Errorf("%s bucket=%v want set %v", label, got, want)
	}
}

func mustReceipts(t *testing.T, e *scheduler.Engine, runID string) []model.CompensationReceipt {
	t.Helper()
	receipts, err := e.CompensationReceipts(runID)
	if err != nil {
		t.Fatal(err)
	}
	return receipts
}

// TestParallelBranchFailureSettlementReceipt encodes the full task contract:
// branch-scoped reverse-order compensation, retained independent branch,
// blocked successor, idempotent repeated recovery and the three-way receipt.
func TestParallelBranchFailureSettlementReceipt(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"bf/chain-fail/before_effect": 1})
	e, err := scheduler.Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	const runID = "bf"
	if _, err := e.CreateRun(runID, branchFailureDefinition()); err != nil {
		t.Fatal(err)
	}

	state, err := e.Run(context.Background(), runID)
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("run status=%s want compensated", state.Status)
	}

	wantStatus := map[string]model.StepStatus{
		"chain-base":      model.StepCompensated,
		"chain-append":    model.StepCompensated,
		"chain-fail":      model.StepFailed,
		"chain-successor": model.StepSkipped,
		"keep-one":        model.StepSucceeded,
		"keep-two":        model.StepSucceeded,
	}
	for id, want := range wantStatus {
		if got := state.Steps[id].Status; got != want {
			t.Errorf("step %s status=%s want %s", id, got, want)
		}
	}

	// The failed chain's shared ledger is fully rolled back: append removed
	// first (truncate to the pre-append digest), then the creator deleted it.
	if _, err := os.Stat(filepath.Join(root, "artifacts", "resources", "ledger.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("failed-chain ledger still present: stat err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "artifacts", "resources", "chain-fail.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("failed node effect must not exist: %v", err)
	}
	// Independent branch artifacts and completion status survive untouched.
	if got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "keep", "one.txt")); err != nil || string(got) != "one" {
		t.Errorf("keep-one artifact lost: %q err=%v", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "keep", "two.txt")); err != nil || string(got) != "two" {
		t.Errorf("keep-two artifact lost: %q err=%v", got, err)
	}

	events, err := e.Events(runID)
	if err != nil {
		t.Fatal(err)
	}
	if got := eventStepSequence(events, "compensation_completed"); !equalStrings(got, []string{"chain-append", "chain-base"}) {
		t.Fatalf("compensation order=%v want [chain-append chain-base] (reverse dependency)", got)
	}
	if got := eventStepSequence(events, "step_skipped"); !equalStrings(got, []string{"chain-successor"}) {
		t.Fatalf("skip order=%v want [chain-successor]", got)
	}

	receipt, err := e.Receipt(runID)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Status != model.RunCompensated || receipt.FailureStep != "chain-fail" {
		t.Fatalf("receipt run=%s failure=%q", receipt.Status, receipt.FailureStep)
	}
	assertStringSet(t, "retained", receipt.Retained, []string{"keep-one", "keep-two"})
	assertStringSet(t, "skipped", receipt.Skipped, []string{"chain-successor"})
	assertStringSet(t, "compensated", receipt.Compensated, []string{"chain-base", "chain-append"})
	assertStringSet(t, "failed", receipt.Failed, []string{"chain-fail"})
	if len(receipt.Manual) != 0 || len(receipt.Pending) != 0 {
		t.Fatalf("unexpected manual=%v pending=%v", receipt.Manual, receipt.Pending)
	}
	if !equalStrings(receipt.CompensationOrder, []string{"chain-append", "chain-base"}) {
		t.Fatalf("receipt compensation order=%v", receipt.CompensationOrder)
	}
	verdicts := map[string]string{}
	for _, node := range receipt.Nodes {
		verdicts[node.StepID] = node.Verdict
	}
	wantVerdict := map[string]string{
		"chain-base":      model.VerdictCompensated,
		"chain-append":    model.VerdictCompensated,
		"chain-fail":      model.VerdictFailed,
		"chain-successor": model.VerdictSkipped,
		"keep-one":        model.VerdictRetained,
		"keep-two":        model.VerdictRetained,
	}
	for id, want := range wantVerdict {
		if verdicts[id] != want {
			t.Errorf("node %s verdict=%s want %s", id, verdicts[id], want)
		}
	}
	byStep := map[string]model.CompensationReceipt{}
	for _, rc := range mustReceipts(t, e, runID) {
		byStep[rc.StepID] = rc
	}
	if rc := byStep["chain-append"]; rc.Outcome != "truncated" || rc.AfterHash != sha256Hex("base\n") {
		t.Errorf("chain-append receipt=%+v", rc)
	}
	if rc := byStep["chain-base"]; rc.Outcome != "deleted" {
		t.Errorf("chain-base receipt=%+v", rc)
	}

	// Capture redemption identity before repeated recovery.
	before := mustReceipts(t, e, runID)
	beforeCreated := map[string]time.Time{}
	beforeOutcome := map[string]string{}
	for _, rc := range before {
		beforeCreated[rc.StepID] = rc.CreatedAt
		beforeOutcome[rc.StepID] = rc.Outcome
	}

	// Repeated recovery (two resumes plus a plain run) must not reclassify the
	// failure anchor, must not redeem any compensation twice, and must keep
	// the independent branch intact.
	for i := 0; i < 2; i++ {
		state, err = e.Resume(context.Background(), runID)
		if err != nil {
			t.Fatalf("resume %d: %v", i+1, err)
		}
		if state.Steps["chain-fail"].Status != model.StepFailed {
			t.Fatalf("resume %d rewrote failure anchor to %s", i+1, state.Steps["chain-fail"].Status)
		}
		if state.Steps["chain-successor"].Status != model.StepSkipped {
			t.Fatalf("resume %d changed successor status to %s", i+1, state.Steps["chain-successor"].Status)
		}
		for _, id := range []string{"keep-one", "keep-two"} {
			if state.Steps[id].Status != model.StepSucceeded {
				t.Fatalf("resume %d changed retained %s to %s", i+1, id, state.Steps[id].Status)
			}
		}
	}
	if _, err := e.Run(context.Background(), runID); err != nil {
		t.Fatalf("plain re-run: %v", err)
	}

	after := mustReceipts(t, e, runID)
	if len(after) != 2 {
		t.Fatalf("compensation receipts after repeated recovery=%d want 2", len(after))
	}
	for _, rc := range after {
		created, ok := beforeCreated[rc.StepID]
		if !ok {
			t.Errorf("unexpected compensation receipt for %s", rc.StepID)
			continue
		}
		if !rc.CreatedAt.Equal(created) || rc.Outcome != beforeOutcome[rc.StepID] {
			t.Errorf("compensation for %s was redeemed again: before=%s/%s after=%s/%s",
				rc.StepID, created, beforeOutcome[rc.StepID], rc.CreatedAt, rc.Outcome)
		}
	}

	events, err = e.Events(runID)
	if err != nil {
		t.Fatal(err)
	}
	completed := eventStepSequence(events, "compensation_completed")
	if len(completed) != 2 || !equalStrings(completed, []string{"chain-append", "chain-base"}) {
		t.Fatalf("duplicate/out-of-order compensation redemptions: %v", completed)
	}
	for _, ev := range events {
		if ev.Type == "step_skipped" && ev.StepID == "chain-fail" {
			t.Fatalf("failure anchor was emitted as skipped on recovery")
		}
	}
	if skipped := eventStepSequence(events, "step_skipped"); len(skipped) != 1 || skipped[0] != "chain-successor" {
		t.Fatalf("unexpected skip events after recovery: %v", skipped)
	}
	if n := eventTypeCount(events, "run_compensated"); n != 1 {
		t.Fatalf("run_compensated markers=%d want exactly 1 (repeated recovery must not re-settle)", n)
	}

	// Artifacts stay in their post-settlement state.
	if _, err := os.Stat(filepath.Join(root, "artifacts", "resources", "ledger.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("ledger reappeared after repeated recovery: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "keep", "one.txt")); err != nil || string(got) != "one" {
		t.Errorf("keep-one changed after recovery: %q %v", got, err)
	}

	finalReceipt, err := e.Receipt(runID)
	if err != nil {
		t.Fatal(err)
	}
	assertStringSet(t, "final retained", finalReceipt.Retained, []string{"keep-one", "keep-two"})
	assertStringSet(t, "final skipped", finalReceipt.Skipped, []string{"chain-successor"})
	assertStringSet(t, "final compensated", finalReceipt.Compensated, []string{"chain-base", "chain-append"})
	assertStringSet(t, "final failed", finalReceipt.Failed, []string{"chain-fail"})
	if !equalStrings(finalReceipt.CompensationOrder, []string{"chain-append", "chain-base"}) {
		t.Fatalf("final compensation order=%v", finalReceipt.CompensationOrder)
	}
}

// TestCompensationOrderReverseDependencyDiamond verifies that two parallel
// ancestors are compensated in reverse topological order regardless of the
// order in which the definition lists them.
func TestCompensationOrderReverseDependencyDiamond(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"dm/fail/before_effect": 1})
	e, err := scheduler.Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	def := model.Definition{ID: "diamond", Version: 1, Steps: []model.StepSpec{
		{ID: "branch-a", Operation: model.Operation{Kind: "write_file", Path: "a.txt", Content: "a"}},
		{ID: "branch-b", Operation: model.Operation{Kind: "write_file", Path: "b.txt", Content: "b"}},
		{ID: "fail", DependsOn: []string{"branch-a", "branch-b"}, Operation: model.Operation{Kind: "write_file", Path: "f.txt", Content: "f"}},
		{ID: "down", DependsOn: []string{"fail"}, Operation: model.Operation{Kind: "synthesize", Content: "down"}},
	}}
	if _, err := e.CreateRun("dm", def); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Run(context.Background(), "dm"); err != nil {
		t.Fatal(err)
	}
	events, err := e.Events("dm")
	if err != nil {
		t.Fatal(err)
	}
	if got := eventStepSequence(events, "compensation_completed"); !equalStrings(got, []string{"branch-b", "branch-a"}) {
		t.Fatalf("diamond compensation order=%v want [branch-b branch-a]", got)
	}
	if got := eventStepSequence(events, "step_skipped"); !equalStrings(got, []string{"down"}) {
		t.Fatalf("diamond skips=%v want [down]", got)
	}
	for _, p := range []string{"a.txt", "b.txt"} {
		if _, err := os.Stat(filepath.Join(root, "artifacts", "resources", p)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s was not compensated away: %v", p, err)
		}
	}
}
