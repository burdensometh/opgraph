package scheduler_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"opgraph/attempts"
	"opgraph/model"
	"opgraph/scheduler"
)

func og19WriteDef(path, content string) model.Definition {
	return model.Definition{ID: "og19-isolation", Version: 1, Steps: []model.StepSpec{
		{ID: "write", Operation: model.Operation{Kind: "write_file", Path: path, Content: content}},
	}}
}

// Same run id AND same relative path in two tenants must yield independent
// runs, physical files, binding summaries and compensation authority.
func TestOG19TenantSameRunAndPathAreIsolated(t *testing.T) {
	root := t.TempDir()
	e, err := scheduler.Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.CreateRunTenant("tenant-a", "shared", og19WriteDef("same.txt", "from-a")); err != nil {
		t.Fatal(err)
	}
	if _, err := e.CreateRunTenant("tenant-b", "shared", og19WriteDef("same.txt", "from-b")); err != nil {
		t.Fatal(err)
	}
	stA, err := e.RunTenant(context.Background(), "tenant-a", "shared")
	if err != nil {
		t.Fatal(err)
	}
	stB, err := e.RunTenant(context.Background(), "tenant-b", "shared")
	if err != nil {
		t.Fatal(err)
	}
	if stA.Status != model.RunCompleted || stB.Status != model.RunCompleted {
		t.Fatalf("statuses a=%s b=%s", stA.Status, stB.Status)
	}
	if stA.TenantID != "tenant-a" || stB.TenantID != "tenant-b" {
		t.Fatalf("run tenant labels: %q %q", stA.TenantID, stB.TenantID)
	}

	contentA, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "tenants", "tenant-a", "same.txt"))
	if err != nil || string(contentA) != "from-a" {
		t.Fatalf("tenant-a physical content=%q err=%v", contentA, err)
	}
	contentB, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "tenants", "tenant-b", "same.txt"))
	if err != nil || string(contentB) != "from-b" {
		t.Fatalf("tenant-b physical content=%q err=%v", contentB, err)
	}
	// The legacy default-tenant resource root must not contain either file.
	if _, err := os.Stat(filepath.Join(root, "artifacts", "resources", "same.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("default resource root leaked tenant file: %v", err)
	}

	bA, err := e.BindingsTenant("tenant-a", "shared")
	if err != nil || len(bA) != 1 || bA[0].TenantID != "tenant-a" || bA[0].Path != "same.txt" {
		t.Fatalf("bindings A=%+v err=%v", bA, err)
	}
	bB, err := e.BindingsTenant("tenant-b", "shared")
	if err != nil || len(bB) != 1 || bB[0].TenantID != "tenant-b" || bB[0].Digest == bA[0].Digest {
		t.Fatalf("bindings B=%+v err=%v", bB, err)
	}

	// A third tenant sees none of the shared run's evidence.
	for _, call := range []func() error{
		func() error { _, err := e.StateTenant("tenant-c", "shared"); return err },
		func() error { _, err := e.EventsTenant("tenant-c", "shared"); return err },
		func() error { _, err := e.BindingsTenant("tenant-c", "shared"); return err },
		func() error { _, err := e.CompensationReceiptsTenant("tenant-c", "shared"); return err },
	} {
		if !errors.Is(call(), scheduler.ErrRunNotFound) {
			t.Fatalf("cross-tenant read not rejected: %v", call())
		}
	}
	// The default tenant has no "shared" run either.
	if _, err := e.State("shared"); !errors.Is(err, scheduler.ErrRunNotFound) {
		t.Fatalf("default tenant resolved named run: %v", err)
	}
	// Named-tenant state directories exist; legacy state/runs/shared does not.
	if _, err := os.Stat(filepath.Join(root, "state", "tenants", "tenant-a", "runs", "shared", "events.jsonl")); err != nil {
		t.Fatalf("tenant-a journal missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "state", "runs", "shared")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("legacy run dir should be absent for named tenant: %v", err)
	}
}

// Recovery (resume) must re-validate the tenant and reconcile the ambiguous
// after-effect boundary inside each tenant's own scope without repeating the
// effect or crossing tenant boundaries.
func TestOG19ResumeReValidatesTenant(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"shared/prepare/after_effect": 2})
	e, err := scheduler.Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	def := model.Definition{ID: "og19-resume", Version: 1, Steps: []model.StepSpec{
		{ID: "prepare", Operation: model.Operation{Kind: "write_file", Path: "prepared.txt", Content: "ready"}},
		{ID: "publish", DependsOn: []string{"prepare"}, Operation: model.Operation{Kind: "append_file", Path: "ledger.txt", Content: "published\n"}},
		{ID: "receipt", DependsOn: []string{"publish"}, Operation: model.Operation{Kind: "synthesize", Content: "receipt-1"}},
		{ID: "independent", Operation: model.Operation{Kind: "write_file", Path: "independent.txt", Content: "kept"}},
	}}
	for _, tenant := range []string{"tenant-a", "tenant-b"} {
		if _, err := e.CreateRunTenant(tenant, "shared", def); err != nil {
			t.Fatal(err)
		}
		state, err := e.RunTenant(context.Background(), tenant, "shared")
		if err != nil {
			t.Fatal(err)
		}
		if state.Steps["prepare"].Status != model.StepRunning {
			t.Fatalf("%s: expected ambiguous running prepare, got %s", tenant, state.Steps["prepare"].Status)
		}
	}
	// An intruder tenant cannot resume a run it does not own.
	if _, err := e.ResumeTenant(context.Background(), "intruder", "shared"); !errors.Is(err, scheduler.ErrRunNotFound) {
		t.Fatalf("intruder resume not rejected: %v", err)
	}
	for _, tenant := range []string{"tenant-a", "tenant-b"} {
		state, err := e.ResumeTenant(context.Background(), tenant, "shared")
		if err != nil {
			t.Fatal(err)
		}
		if state.Status != model.RunCompleted {
			t.Fatalf("%s resume status=%s", tenant, state.Status)
		}
		got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "tenants", tenant, "prepared.txt"))
		if err != nil || string(got) != "ready" {
			t.Fatalf("%s prepared content=%q err=%v", tenant, got, err)
		}
	}
}

// Clone copies only the immutable definition within the caller's tenant. A
// source run id owned by another tenant is invisible; the clone gets fresh
// identity and no merged bindings or compensation authority.
func TestOG19CloneReValidatesTenantAndDoesNotMergeOwnership(t *testing.T) {
	root := t.TempDir()
	e, err := scheduler.Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	def := model.Definition{ID: "og19-clone", Version: 1, Steps: []model.StepSpec{
		{ID: "prepare", Operation: model.Operation{Kind: "write_file", Path: "p.txt", Content: "p"}},
		{ID: "audit", Operation: model.Operation{Kind: "write_file", Path: "a.txt", Content: "a"}},
	}}
	if _, err := e.CreateRunTenant("tenant-a", "src", def); err != nil {
		t.Fatal(err)
	}
	src, err := e.RunTenant(context.Background(), "tenant-a", "src")
	if err != nil {
		t.Fatal(err)
	}
	if src.Status != model.RunCompleted {
		t.Fatalf("source status=%s", src.Status)
	}
	srcBindings, err := e.BindingsTenant("tenant-a", "src")
	if err != nil || len(srcBindings) != 2 {
		t.Fatalf("source bindings=%d err=%v", len(srcBindings), err)
	}

	// Cross-tenant clone reference is rejected before any destination is made.
	if _, err := e.CloneRunTenant("tenant-b", "src", "cpy-from-b"); !errors.Is(err, scheduler.ErrRunNotFound) {
		t.Fatalf("cross-tenant clone not rejected: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "state", "tenants", "tenant-b", "runs", "cpy-from-b")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("cross-tenant clone created destination state")
	}

	clone, err := e.CloneRunTenant("tenant-a", "src", "cpy")
	if err != nil {
		t.Fatal(err)
	}
	if clone.TenantID != "tenant-a" || clone.Status != model.RunPending || clone.DefinitionID != "og19-clone" {
		t.Fatalf("unexpected clone state: %+v", clone)
	}
	// Destination idempotency boundary.
	if _, err := e.CloneRunTenant("tenant-a", "src", "cpy"); !errors.Is(err, scheduler.ErrRunExists) {
		t.Fatalf("duplicate clone destination: %v", err)
	}
	// The clone starts with no bindings or receipts of its own.
	if cb, _ := e.BindingsTenant("tenant-a", "cpy"); len(cb) != 0 {
		t.Fatalf("clone inherited %d bindings", len(cb))
	}
	if cr, _ := e.CompensationReceiptsTenant("tenant-a", "cpy"); len(cr) != 0 {
		t.Fatalf("clone inherited %d compensation receipts", len(cr))
	}
	// The file-backed clone deliberately keeps the same relative paths as the
	// source; write_file's create-new semantics then collide within the tenant
	// on re-execution (the tenant boundary is not a per-run path namespace).
	// To prove the clone is an independently executable run with its own
	// ownership records, clone a synthesize-only definition (no mutable paths).
	synDef := model.Definition{ID: "og19-clone-syn", Version: 1, Steps: []model.StepSpec{
		{ID: "one", Operation: model.Operation{Kind: "synthesize", Content: "syn-one"}},
		{ID: "two", DependsOn: []string{"one"}, Operation: model.Operation{Kind: "synthesize", Content: "syn-two"}},
	}}
	if _, err := e.CreateRunTenant("tenant-a", "synsrc", synDef); err != nil {
		t.Fatal(err)
	}
	if _, err := e.RunTenant(context.Background(), "tenant-a", "synsrc"); err != nil {
		t.Fatal(err)
	}
	synClone, err := e.CloneRunTenant("tenant-a", "synsrc", "cpysyn")
	if err != nil {
		t.Fatal(err)
	}
	if synClone.Status != model.RunPending {
		t.Fatalf("syn clone status=%s", synClone.Status)
	}
	cloneRun, err := e.RunTenant(context.Background(), "tenant-a", "cpysyn")
	if err != nil {
		t.Fatal(err)
	}
	if cloneRun.Status != model.RunCompleted {
		t.Fatalf("clone run status=%s", cloneRun.Status)
	}
	cloneBindings, err := e.BindingsTenant("tenant-a", "cpysyn")
	if err != nil || len(cloneBindings) != 2 {
		t.Fatalf("clone bindings=%d err=%v", len(cloneBindings), err)
	}
	srcAttempts := map[string]bool{}
	for _, b := range srcBindings {
		srcAttempts[b.AttemptID] = true
	}
	synSrcBindings, _ := e.BindingsTenant("tenant-a", "synsrc")
	for _, b := range synSrcBindings {
		srcAttempts[b.AttemptID] = true
	}
	for _, b := range cloneBindings {
		if b.TenantID != "tenant-a" || srcAttempts[b.AttemptID] {
			t.Fatalf("clone binding merged source identity: %+v", b)
		}
	}
	// The source runs are untouched by cloning.
	srcAgain, err := e.StateTenant("tenant-a", "src")
	if err != nil || srcAgain.Status != model.RunCompleted {
		t.Fatalf("source changed after clone: %+v err=%v", srcAgain, err)
	}
	synAgain, err := e.StateTenant("tenant-a", "synsrc")
	if err != nil || synAgain.Status != model.RunCompleted {
		t.Fatalf("syn source changed after clone: %+v err=%v", synAgain, err)
	}
}

// og19MutatingFault rewrites tenant-a's prepare artifact during the later
// publish step's before-effect hook, forcing compensation into the manual
// resolution path (digest mismatch) inside one run.
type og19MutatingFault struct{ root string }

func (f *og19MutatingFault) Check(runID, stepID string, point attempts.FaultPoint) error {
	if runID == "manual" && stepID == "publish" && point == attempts.BeforeEffect {
		p := filepath.Join(f.root, "artifacts", "resources", "tenants", "tenant-a", "manual.txt")
		if err := os.WriteFile(p, []byte("changed-by-operator"), 0o644); err != nil {
			return err
		}
		return errors.New("og19 injected publish failure")
	}
	return nil
}

func og19ManualDef() model.Definition {
	return model.Definition{ID: "og19-manual", Version: 1, Steps: []model.StepSpec{
		{ID: "prepare", Operation: model.Operation{Kind: "write_file", Path: "manual.txt", Content: "original"}},
		{ID: "publish", DependsOn: []string{"prepare"}, Operation: model.Operation{Kind: "write_file", Path: "other.txt", Content: "x"}},
	}}
}

// Manual confirmation must re-validate the tenant and the specific manual
// resolution reference before appending the confirmation or transitioning.
func TestOG19ManualConfirmReValidatesTenant(t *testing.T) {
	root := t.TempDir()
	e, err := scheduler.Open(root, &og19MutatingFault{root: root})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.CreateRunTenant("tenant-a", "manual", og19ManualDef()); err != nil {
		t.Fatal(err)
	}
	state, err := e.RunTenant(context.Background(), "tenant-a", "manual")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunManual {
		t.Fatalf("expected manual_resolution, got %s (failure=%s)", state.Status, state.FailureStep)
	}
	prepare := state.Steps["prepare"]
	if prepare.Status != model.StepManual || prepare.Binding == nil {
		t.Fatalf("prepare not parked for manual confirmation: %+v", prepare)
	}
	ownAttempt := prepare.AttemptID

	// Another tenant cannot confirm a run it does not own.
	if _, err := e.ConfirmManualTenant("tenant-b", "manual", scheduler.ManualConfirmRequest{StepID: "prepare"}); !errors.Is(err, scheduler.ErrRunNotFound) {
		t.Fatalf("cross-tenant confirm not rejected: %v", err)
	}

	eventsBefore, err := e.EventsTenant("tenant-a", "manual")
	if err != nil {
		t.Fatal(err)
	}
	// A mismatched/foreign attempt reference inside the same tenant is a
	// cross-reference rejection and must not append a confirmation event.
	if _, err := e.ConfirmManualTenant("tenant-a", "manual", scheduler.ManualConfirmRequest{
		StepID: "prepare", AttemptID: "og19-foreign-attempt",
	}); !errors.Is(err, model.ErrCrossTenant) {
		t.Fatalf("foreign attempt confirm not rejected: %v", err)
	}
	eventsAfter, err := e.EventsTenant("tenant-a", "manual")
	if err != nil {
		t.Fatal(err)
	}
	if len(eventsAfter) != len(eventsBefore) {
		t.Fatalf("rejected confirm appended %d events", len(eventsAfter)-len(eventsBefore))
	}

	// The owning tenant's confirmation closes the manual loop.
	confirmed, err := e.ConfirmManualTenant("tenant-a", "manual", scheduler.ManualConfirmRequest{
		StepID: "prepare", AttemptID: ownAttempt, Note: "operator accepted changed content",
	})
	if err != nil {
		t.Fatalf("owner confirm failed: %v", err)
	}
	if confirmed.Status != model.RunCompensated {
		t.Fatalf("run status after confirm=%s", confirmed.Status)
	}
	if confirmed.Steps["prepare"].Status != model.StepCompensated {
		t.Fatalf("step status after confirm=%s", confirmed.Steps["prepare"].Status)
	}
	// Confirmation is an acknowledgement, not a forced delete: the changed
	// content the human reviewed must remain.
	content, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "tenants", "tenant-a", "manual.txt"))
	if err != nil || string(content) != "changed-by-operator" {
		t.Fatalf("manual confirm altered resource: %q err=%v", content, err)
	}
	events, _ := e.EventsTenant("tenant-a", "manual")
	if events[len(events)-1].Type != "manual_confirmed" {
		t.Fatalf("last event=%s", events[len(events)-1].Type)
	}
	// Re-confirming an already closed step is rejected.
	if _, err := e.ConfirmManualTenant("tenant-a", "manual", scheduler.ManualConfirmRequest{StepID: "prepare"}); !errors.Is(err, scheduler.ErrManualNotPending) {
		t.Fatalf("repeat confirm not rejected: %v", err)
	}
}
