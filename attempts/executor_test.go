package attempts

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"opgraph/artifacts"
	"opgraph/model"
)

func newTestExecutor(t *testing.T, faults FaultInjector) (*Executor, *artifacts.Store, string) {
	t.Helper()
	root := t.TempDir()
	store, err := artifacts.New(filepath.Join(root, "artifacts"))
	if err != nil {
		t.Fatal(err)
	}
	exec, err := NewExecutor(filepath.Join(root, "attempts"), store, faults)
	if err != nil {
		t.Fatal(err)
	}
	return exec, store, root
}

func writeSpec(id, path, content string) model.StepSpec {
	return model.StepSpec{ID: id, Operation: model.Operation{Kind: "write_file", Path: path, Content: content}}
}

func appendSpec(id, path, content string) model.StepSpec {
	return model.StepSpec{ID: id, Operation: model.Operation{Kind: "append_file", Path: path, Content: content}}
}

// A completed receipt must be taken over without replaying the effect, even
// when the executor is invoked repeatedly with the same stable identity.
func TestCompletedReceiptIsIdempotentAndNeverRepeatsEffect(t *testing.T) {
	exec, _, root := newTestExecutor(t, NoFaults{})
	spec := writeSpec("s1", "a.txt", "hello")
	first, err := exec.Execute(context.Background(), "run", spec, "att-1")
	if err != nil {
		t.Fatal(err)
	}
	if first.Reused || first.Outcome != "applied" {
		t.Fatalf("first call outcome=%+v", first)
	}
	info, _ := os.Stat(filepath.Join(root, "artifacts", "resources", "a.txt"))
	mtime := info.ModTime()
	second, err := exec.Execute(context.Background(), "run", spec, "att-1")
	if err != nil {
		t.Fatal(err)
	}
	if !second.Reused || second.Outcome != OutcomeAdoptedCompleted {
		t.Fatalf("second call outcome=%+v", second)
	}
	if second.Binding.Digest != first.Binding.Digest {
		t.Fatalf("adopted binding diverged: %v vs %v", second.Binding, first.Binding)
	}
	info2, _ := os.Stat(filepath.Join(root, "artifacts", "resources", "a.txt"))
	if !info2.ModTime().Equal(mtime) {
		t.Fatal("resource was rewritten while taking over a completed receipt")
	}
}

// Crash between effect and completed receipt: the intent receipt plus an
// already-present matching file must be adopted as a dangling effect.
func TestIntentWithMatchingDanglingWriteIsAdopted(t *testing.T) {
	exec, _, root := newTestExecutor(t, NoFaults{})
	spec := writeSpec("s2", "b.txt", "payload")
	if _, err := exec.Execute(context.Background(), "run", spec, "att-2"); err != nil {
		t.Fatal(err)
	}
	// Simulate the crash window: roll the completed receipt back to intent.
	record, err := exec.Probe("run", "att-2")
	if err != nil {
		t.Fatal(err)
	}
	record.Phase = model.PhaseIntent
	record.Binding = nil
	if err := exec.save(record); err != nil {
		t.Fatal(err)
	}
	result, err := exec.Execute(context.Background(), "run", spec, "att-2")
	if err != nil {
		t.Fatal(err)
	}
	if !result.Reused || result.Outcome != OutcomeAdoptedDangling {
		t.Fatalf("expected dangling adoption, got %+v err=%v", result, err)
	}
	got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "b.txt"))
	if err != nil || string(got) != "payload" {
		t.Fatalf("resource content wrong: %q %v", got, err)
	}
}

// An intent receipt whose resource never landed is genuinely unapplied and
// must be re-executed, then completed under the same stable identity.
func TestIntentWithoutResourceIsReexecutedOnce(t *testing.T) {
	exec, _, root := newTestExecutor(t, NoFaults{})
	spec := writeSpec("s3", "c.txt", "fresh")
	record := model.AttemptRecord{ID: "att-3", RunID: "run", StepID: "s3", Phase: model.PhaseIntent, Status: model.StepRunning, OpKind: "write_file", OpPath: "c.txt", Fingerprint: fingerprint(spec.Operation), StartedAt: recordTime()}
	if err := exec.save(record); err != nil {
		t.Fatal(err)
	}
	result, err := exec.Execute(context.Background(), "run", spec, "att-3")
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != OutcomeReexecuted || result.Reused {
		t.Fatalf("expected re-execution, got %+v", result)
	}
	got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "c.txt"))
	if err != nil || string(got) != "fresh" {
		t.Fatalf("effect missing after re-execution: %q %v", got, err)
	}
	// A second call must now adopt, never write again.
	again, err := exec.Execute(context.Background(), "run", spec, "att-3")
	if err != nil || again.Outcome != OutcomeAdoptedCompleted {
		t.Fatalf("expected completed adoption, got %+v err=%v", again, err)
	}
}

// A foreign file at the intended path is a conflicting dangling effect: the
// executor must refuse to overwrite it and park the step in manual state.
func TestIntentWithForeignContentIsConflictNotOverwrite(t *testing.T) {
	exec, store, _ := newTestExecutor(t, NoFaults{})
	spec := writeSpec("s4", "d.txt", "mine")
	abs, _ := store.Resolve("d.txt")
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(abs, []byte("someone else was here"), 0o644); err != nil {
		t.Fatal(err)
	}
	record := model.AttemptRecord{ID: "att-4", RunID: "run", StepID: "s4", Phase: model.PhaseIntent, Status: model.StepRunning, OpKind: "write_file", OpPath: "d.txt", Fingerprint: fingerprint(spec.Operation), StartedAt: recordTime()}
	if err := exec.save(record); err != nil {
		t.Fatal(err)
	}
	_, err := exec.Execute(context.Background(), "run", spec, "att-4")
	if !errors.Is(err, ErrEffectConflict) {
		t.Fatalf("got %v", err)
	}
	got, _ := os.ReadFile(abs)
	if string(got) != "someone else was here" {
		t.Fatalf("foreign content was overwritten: %q", got)
	}
}

// A tampered resource behind a completed receipt fails verification instead
// of being silently adopted.
func TestCompletedReceiptWithTamperedResourceIsConflict(t *testing.T) {
	exec, store, _ := newTestExecutor(t, NoFaults{})
	spec := writeSpec("s5", "e.txt", "original")
	if _, err := exec.Execute(context.Background(), "run", spec, "att-5"); err != nil {
		t.Fatal(err)
	}
	abs, _ := store.Resolve("e.txt")
	if err := os.WriteFile(abs, []byte("tampered"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := exec.Execute(context.Background(), "run", spec, "att-5")
	if !errors.Is(err, ErrEffectConflict) {
		t.Fatalf("got %v", err)
	}
}

// A pre-effect failure closes the attempt identity; a second attempt under the
// same ID is rejected while a fresh ID executes normally.
func TestFailedAttemptIdentityIsClosedAndFreshIdentityExecutes(t *testing.T) {
	exec, _, root := newTestExecutor(t, NewScriptedFaults(map[string]int{"run/s6/before_effect": 1}))
	spec := writeSpec("s6", "f.txt", "later")
	if _, err := exec.Execute(context.Background(), "run", spec, "att-6"); !errors.Is(err, ErrInjectedBeforeEffect) {
		t.Fatalf("got %v", err)
	}
	if _, err := exec.Execute(context.Background(), "run", spec, "att-6"); !errors.Is(err, ErrAttemptClosed) {
		t.Fatalf("got %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "artifacts", "resources", "f.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("a pre-effect failure must leave no resource behind")
	}
	result, err := exec.Execute(context.Background(), "run", spec, "att-7")
	if err != nil || result.Outcome != "applied" {
		t.Fatalf("fresh attempt failed: %+v %v", result, err)
	}
}

// An append whose fragment already landed is adopted; a partial foreign write
// is a conflict; and an unchanged file is re-appended exactly once.
func TestAppendAdjudication(t *testing.T) {
	exec, store, root := newTestExecutor(t, NoFaults{})
	base, _ := store.Resolve("g.log")
	if err := os.MkdirAll(filepath.Dir(base), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(base, []byte("base\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	spec := appendSpec("s7", "g.log", "extra\n")
	pre, err := exec.preSnapshot("g.log")
	if err != nil {
		t.Fatal(err)
	}

	// Case 1: fragment present at the recorded offset -> dangling adoption.
	if err := os.WriteFile(base, []byte("base\nextra\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	record := model.AttemptRecord{ID: "att-8", RunID: "run", StepID: "s7", Phase: model.PhaseIntent, Status: model.StepRunning, OpKind: "append_file", OpPath: "g.log", Fingerprint: fingerprint(spec.Operation), PreSnapshot: pre, StartedAt: recordTime()}
	if err := exec.save(record); err != nil {
		t.Fatal(err)
	}
	result, err := exec.Execute(context.Background(), "run", spec, "att-8")
	if err != nil || result.Outcome != OutcomeAdoptedDangling {
		t.Fatalf("case1 got %+v %v", result, err)
	}
	got, _ := os.ReadFile(base)
	if string(got) != "base\nextra\n" {
		t.Fatalf("case1 content=%q", got)
	}

	// Case 2: unchanged pre-snapshot file -> single re-execution, no duplicate.
	if err := os.WriteFile(base, []byte("base\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	record.ID = "att-9"
	record.Binding = nil
	record.Phase = model.PhaseIntent
	if err := exec.save(record); err != nil {
		t.Fatal(err)
	}
	result, err = exec.Execute(context.Background(), "run", spec, "att-9")
	if err != nil || result.Outcome != OutcomeReexecuted {
		t.Fatalf("case2 got %+v %v", result, err)
	}
	got, _ = os.ReadFile(base)
	if string(got) != "base\nextra\n" {
		t.Fatalf("case2 content=%q", got)
	}

	// Case 3: a stale pre-snapshot (its recorded prefix hash no longer matches
	// the physical prefix) represents another writer mutating the resource.
	if err := os.WriteFile(base, []byte("BAZ!!extra\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	pre3 := &model.AttemptPreSnapshot{Existed: true, Size: 5, Hash: digestBytes([]byte("base\n"))}
	record3 := model.AttemptRecord{ID: "att-10", RunID: "run", StepID: "s7", Phase: model.PhaseIntent, Status: model.StepRunning, OpKind: "append_file", OpPath: "g.log", Fingerprint: fingerprint(spec.Operation), PreSnapshot: pre3, StartedAt: recordTime()}
	if err := exec.save(record3); err != nil {
		t.Fatal(err)
	}
	if _, err := exec.Execute(context.Background(), "run", spec, "att-10"); !errors.Is(err, ErrEffectConflict) {
		t.Fatalf("case3 got %v", err)
	}
	got, _ = os.ReadFile(filepath.Join(root, "artifacts", "resources", "g.log"))
	if string(got) != "BAZ!!extra\n" {
		t.Fatalf("case3 mutated resource: %q", got)
	}
}

// A corrupt receipt file cannot be adjudicated and must surface as a
// manual-resolution condition, never as a blind re-execution.
func TestCorruptReceiptIsManualCondition(t *testing.T) {
	exec, _, _ := newTestExecutor(t, NoFaults{})
	path := exec.receiptPath("run", "att-bad")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := exec.Execute(context.Background(), "run", writeSpec("s8", "x.txt", "x"), "att-bad")
	if !errors.Is(err, ErrReceiptCorrupt) {
		t.Fatalf("got %v", err)
	}
}

// Reusing a stable attempt identity for a different step is a hard conflict.
func TestAttemptIdentityReusedForAnotherStepConflicts(t *testing.T) {
	exec, _, _ := newTestExecutor(t, NoFaults{})
	if _, err := exec.Execute(context.Background(), "run", writeSpec("s9", "h.txt", "h"), "att-11"); err != nil {
		t.Fatal(err)
	}
	_, err := exec.Execute(context.Background(), "run", writeSpec("other", "i.txt", "i"), "att-11")
	if !errors.Is(err, ErrAttemptConflict) {
		t.Fatalf("got %v", err)
	}
}

func recordTime() time.Time { return time.Now().UTC() }
