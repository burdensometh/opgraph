package scheduler

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"opgraph/attempts"
	"opgraph/model"
	"opgraph/recovery"
)

func og10EngineSHA(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// og10WriteLegacyFile writes v1 records with the real encoder under root/legacy.
func og10WriteLegacyFile(t *testing.T, root, name string, records []recovery.V1Record) string {
	t.Helper()
	path := filepath.Join(root, "legacy", name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := recovery.EncodeV1(f, records); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func og10WriteEngineResource(t *testing.T, root, rel, content string) {
	t.Helper()
	abs := filepath.Join(root, "artifacts", "resources", filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(abs, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func og10ContinueDefinition() model.Definition {
	return model.Definition{ID: "legacy-def", Version: 1, Steps: []model.StepSpec{
		{ID: "prepare", Operation: model.Operation{Kind: "write_file", Path: "mig/prepare.txt", Content: "legacy-content"}},
		{ID: "continue-step", DependsOn: []string{"prepare"}, Operation: model.Operation{Kind: "write_file", Path: "mig/continue.txt", Content: "v2-continues"}},
	}}
}

// TestOG10EngineMigrateThenResumeContinuesTheRun verifies the full promise:
// migration rebuilds order/binding/receipt, the v2 engine loads the seeded
// definition, Resume runs only the missing tail and completes without
// repeating the legacy effect.
func TestOG10EngineMigrateThenResumeContinuesTheRun(t *testing.T) {
	root := t.TempDir()
	e, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	def := og10ContinueDefinition()
	// The legacy artifact really exists on disk with the attested content.
	og10WriteEngineResource(t, root, "mig/prepare.txt", "legacy-content")
	legacyPath := og10WriteLegacyFile(t, root, "mig-run.jsonl", []recovery.V1Record{
		{Run: "mig-run-1", Kind: "run_created", UnixMS: 1704067200000, Payload: []byte(`{"definition":"legacy-def","version":1}`)},
		{Run: "mig-run-1", Kind: "step_succeeded", Step: "prepare", Attempt: "legacy-prep-1", UnixMS: 1704067201000,
			Payload: []byte(fmt.Sprintf(`{"path":"mig/prepare.txt","digest":"%s"}`, og10EngineSHA("legacy-content")))},
	})

	report, err := e.MigrateLegacy(context.Background(), legacyPath, WithMigrationDefinitions(map[string]model.Definition{"mig-run-1": def}))
	if err != nil {
		t.Fatalf("MigrateLegacy: %v", err)
	}
	if report.Totals.Bindings != 1 || report.Runs[0].EventsAppended != 3 {
		t.Fatalf("migration report wrong: %+v", report.Totals)
	}

	state, err := e.State("mig-run-1")
	if err != nil {
		t.Fatalf("State after migration (definition must be seeded): %v", err)
	}
	if state.Status != model.RunPending {
		t.Fatalf("pre-resume status=%s want pending", state.Status)
	}
	prepare := state.Steps["prepare"]
	if prepare.Status != model.StepSucceeded || prepare.Binding == nil || prepare.AttemptID != "legacy-prep-1" {
		t.Fatalf("migrated prepare state wrong: %+v", prepare)
	}
	if prepare.Binding.Digest != og10EngineSHA("legacy-content") {
		t.Fatalf("binding digest not verified full digest: %s", prepare.Binding.Digest)
	}
	receipt, err := e.executor.Probe("mig-run-1", "legacy-prep-1")
	if err != nil || receipt.Binding == nil {
		t.Fatalf("legacy attempt receipt not restored: %+v err=%v", receipt, err)
	}
	if bs, _ := e.Bindings("mig-run-1"); len(bs) != 1 {
		t.Fatalf("bindings=%d want 1", len(bs))
	}

	// Resume in the v2 engine: only continue-step should execute.
	final, err := e.Resume(context.Background(), "mig-run-1")
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if final.Status != model.RunCompleted {
		t.Fatalf("final status=%s", final.Status)
	}
	if got, _ := os.ReadFile(filepath.Join(root, "artifacts", "resources", "mig", "prepare.txt")); string(got) != "legacy-content" {
		t.Fatalf("legacy effect was repeated or altered: %q", got)
	}
	if got, _ := os.ReadFile(filepath.Join(root, "artifacts", "resources", "mig", "continue.txt")); string(got) != "v2-continues" {
		t.Fatalf("v2 tail artifact missing/wrong: %q", got)
	}
	if bs, _ := e.Bindings("mig-run-1"); len(bs) != 2 {
		t.Fatalf("bindings after resume=%d want 2", len(bs))
	}
	events, err := e.Events("mig-run-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 8 {
		t.Fatalf("events=%d want 8 (3 migrated + 5 v2 tail)", len(events))
	}
	types := make([]string, len(events))
	for i, ev := range events {
		types[i] = ev.Type
	}
	wantTail := []string{"run_resumed", "step_started", "effect_applied", "step_succeeded", "run_completed"}
	gotTail := types[3:]
	if fmt.Sprint(gotTail) != fmt.Sprint(wantTail) {
		t.Fatalf("v2 tail order wrong: %v want %v (full=%v)", gotTail, wantTail, types)
	}

	// Re-opening the migration after the mixed v1/v2 tail must not duplicate.
	report2, err := e.MigrateLegacy(context.Background(), legacyPath, WithMigrationDefinitions(map[string]model.Definition{"mig-run-1": def}))
	if err != nil {
		t.Fatalf("re-migrate after continuation: %v", err)
	}
	if report2.Totals.EventsAppended != 0 {
		t.Fatalf("re-migration appended %d events", report2.Totals.EventsAppended)
	}
	events2, _ := e.Events("mig-run-1")
	if len(events2) != 8 {
		t.Fatalf("events after re-migrate=%d want 8", len(events2))
	}
}

// TestOG10EnginePendingResourceIsNeverCompensated proves an ownerless claim
// stays in the pending queue and is excluded from compensation planning even
// when a later v2 step fails.
func TestOG10EnginePendingResourceIsNeverCompensated(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"pend-run/finish/before_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	def := model.Definition{ID: "pend-def", Version: 1, Steps: []model.StepSpec{
		// prepare's legacy claim cannot be proven (digest mismatch); migration
		// queues it and emits no binding, so compensation must skip it.
		{ID: "prepare", Operation: model.Operation{Kind: "write_file", Path: "pend/owned.txt", Content: "definition-content"}},
		{ID: "finish", DependsOn: []string{"prepare"}, Operation: model.Operation{Kind: "write_file", Path: "pend/finish.txt", Content: "must-not-run"}},
	}}
	// The real bytes differ from the legacy attested digest on purpose.
	og10WriteEngineResource(t, root, "pend/owned.txt", "actually-legacy-bytes")
	legacyPath := og10WriteLegacyFile(t, root, "pend-run.jsonl", []recovery.V1Record{
		{Run: "pend-run", Kind: "run_created", UnixMS: 1704067200000, Payload: []byte(`{"definition":"pend-def","version":1}`)},
		{Run: "pend-run", Kind: "step_succeeded", Step: "prepare", Attempt: "pend-prep-1", UnixMS: 1704067201000,
			Payload: []byte(fmt.Sprintf(`{"path":"pend/owned.txt","digest":"%s"}`, og10EngineSHA("claimed-different-content")))},
	})
	if _, err := e.MigrateLegacy(context.Background(), legacyPath, WithMigrationDefinitions(map[string]model.Definition{"pend-run": def})); err != nil {
		t.Fatal(err)
	}
	pending, err := e.PendingArtifacts("pend-run")
	if err != nil || len(pending) != 1 || pending[0].Reason != "digest_mismatch" {
		t.Fatalf("pending wrong: %+v err=%v", pending, err)
	}
	if bs, _ := e.Bindings("pend-run"); len(bs) != 0 {
		t.Fatalf("unprovable claim must not be bound: %+v", bs)
	}

	state, err := e.Run(context.Background(), "pend-run")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("status=%s want compensated", state.Status)
	}
	got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "pend", "owned.txt"))
	if err != nil {
		t.Fatalf("ownerless resource was deleted or moved: %v", err)
	}
	if string(got) != "actually-legacy-bytes" {
		t.Fatalf("ownerless resource content changed: %q", got)
	}
	if _, err := os.Stat(filepath.Join(root, "artifacts", "resources", "pend", "finish.txt")); !os.IsNotExist(err) {
		t.Fatalf("failed step effect should not exist, stat err=%v", err)
	}
	receipts, err := e.CompensationReceipts("pend-run")
	if err != nil {
		t.Fatal(err)
	}
	if len(receipts) != 0 {
		t.Fatalf("no compensation receipt may target an unbound pending resource: %+v", receipts)
	}
	pending2, _ := e.PendingArtifacts("pend-run")
	if len(pending2) != 1 {
		t.Fatalf("pending queue changed during run: %d", len(pending2))
	}
}

// TestOG10EngineMigrateRejectsConflictingDefinition covers the no-overwrite
// rule when a stored definition disagrees with the seeded one.
func TestOG10EngineMigrateRejectsConflictingDefinition(t *testing.T) {
	root := t.TempDir()
	e, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	good := og10ContinueDefinition()
	legacyPath := og10WriteLegacyFile(t, root, "def-run.jsonl", []recovery.V1Record{
		{Run: "def-run", Kind: "run_created", UnixMS: 1, Payload: []byte(`{"definition":"legacy-def","version":1}`)},
	})
	if _, err := e.MigrateLegacy(context.Background(), legacyPath, WithMigrationDefinitions(map[string]model.Definition{"def-run": good})); err != nil {
		t.Fatal(err)
	}
	other := model.Definition{ID: "different", Version: 1, Steps: []model.StepSpec{
		{ID: "only", Operation: model.Operation{Kind: "write_file", Path: "x.txt", Content: "x"}},
	}}
	_, err = e.MigrateLegacy(context.Background(), legacyPath, WithMigrationDefinitions(map[string]model.Definition{"def-run": other}))
	if !errors.Is(err, recovery.ErrDefinitionConflict) {
		t.Fatalf("expected ErrDefinitionConflict, got %v", err)
	}
}
