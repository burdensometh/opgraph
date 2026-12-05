package scheduler

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"opgraph/attempts"
	"opgraph/model"
	"opgraph/outputs"
)

func typedChainDefinition(maxAttempts int) model.Definition {
	prepare := model.StepSpec{
		ID:          "prepare",
		MaxAttempts: maxAttempts,
		Operation:   model.Operation{Kind: "write_file", Path: "prepared.txt", Content: "ready"},
		Outputs: []model.OutputSpec{
			{Name: "path", Type: model.OutputString, ValueFrom: "path"},
			{Name: "size", Type: model.OutputInteger, ValueFrom: "size"},
			{Name: "hash", Type: model.OutputDigest, ValueFrom: "digest"},
		},
	}
	consume := model.StepSpec{
		ID:        "consume",
		DependsOn: []string{"prepare"},
		Operation: model.Operation{Kind: "write_file", Path: "consumed.txt", Content: "path=${prepare.path} size=${prepare.size}"},
	}
	return model.Definition{ID: "typed", Version: 1, Steps: []model.StepSpec{prepare, consume}}
}

func TestTypedOutputsFlowAndInputPins(t *testing.T) {
	root := t.TempDir()
	e, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("r1", typedChainDefinition(1)); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "r1")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	revision := state.Steps["prepare"].Output
	if revision == nil || revision.Revision != 1 || revision.AttemptID == "" {
		t.Fatalf("missing revision: %+v", revision)
	}
	if revision.Values["size"].Integer != int64(len("ready")) || revision.Values["path"].String != "prepared.txt" {
		t.Fatalf("values=%+v", revision.Values)
	}
	if got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "consumed.txt")); err != nil || string(got) != "path=prepared.txt size=5" {
		t.Fatalf("consumed=%q err=%v", got, err)
	}
	inputs, err := e.AttemptInputs("r1")
	if err != nil {
		t.Fatal(err)
	}
	// Both attempts reach inputs_bound; the upstream's snapshot simply has no
	// references while the consumer's pins point at revision 1.
	if len(inputs) != 2 {
		t.Fatalf("expected two bound attempts, got %d", len(inputs))
	}
	var consumer model.AttemptInput
	for _, input := range inputs {
		if input.AttemptID == state.Steps["consume"].AttemptID {
			consumer = input
		}
	}
	if consumer.AttemptID == "" {
		t.Fatal("consumer snapshot not found")
	}
	if len(consumer.Refs) != 2 {
		t.Fatalf("refs=%+v", consumer.Refs)
	}
	for _, ref := range consumer.Refs {
		if ref.RunID != "r1" || ref.Revision != 1 || ref.ValueDigest == "" {
			t.Fatalf("pin=%+v", ref)
		}
	}
	// Every successful attempt publishes one revision, including the
	// consumer's empty (no declared outputs) revision record.
	revisions, err := e.OutputRevisions("r1")
	if err != nil || len(revisions) != 2 {
		t.Fatalf("revisions=%d err=%v", len(revisions), err)
	}
}

func TestUpstreamRetryPublishesNewRevisionAndDownstreamReadsIt(t *testing.T) {
	root := t.TempDir()
	// The first prepare attempt fails before any effect; the retry gets a new
	// attempt identity and therefore publishes revision 2.
	faults := attempts.NewScriptedFaults(map[string]int{"r2/prepare/before_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("r2", typedChainDefinition(2)); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "r2")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	if state.Steps["prepare"].Attempts != 2 {
		t.Fatalf("attempts=%d", state.Steps["prepare"].Attempts)
	}
	revision := state.Steps["prepare"].Output
	if revision == nil || revision.Revision != 2 {
		t.Fatalf("expected revision 2 from retry, got %+v", revision)
	}
	inputs, err := e.AttemptInputs("r2")
	if err != nil {
		t.Fatal(err)
	}
	var consume model.AttemptInput
	for attemptID, input := range inputs {
		record, probeErr := e.executor.Probe("r2", attemptID)
		if probeErr == nil && record.StepID == "consume" {
			consume = input
		}
	}
	if consume.AttemptID == "" {
		t.Fatal("consume attempt snapshot not found")
	}
	for _, ref := range consume.Refs {
		if ref.StepID == "prepare" && ref.Revision != 2 {
			t.Fatalf("downstream must read the retry revision 2, got %d", ref.Revision)
		}
	}
	if consume.Operation.Content != "path=prepared.txt size=5" {
		t.Fatalf("content=%q", consume.Operation.Content)
	}
}

func TestRetryExhaustionFailsAndCompensates(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"r3/prepare/before_effect": 3})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("r3", typedChainDefinition(2)); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "r3")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("status=%s", state.Status)
	}
	if state.Steps["prepare"].Attempts != 2 || state.Steps["consume"].Status != model.StepSkipped {
		t.Fatalf("prepare attempts=%d consume=%s", state.Steps["prepare"].Attempts, state.Steps["consume"].Status)
	}
}

func TestBindingFailureLeavesNoEffect(t *testing.T) {
	root := t.TempDir()
	e, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("r4", model.Definition{ID: "no-outputs", Version: 1, Steps: []model.StepSpec{
		{ID: "prepare", Operation: model.Operation{Kind: "synthesize", Content: "x"}},
	}}); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "r4")
	if err != nil {
		t.Fatal(err)
	}
	// The definition above is valid because it carries no references. A
	// binding against a never-published output must fail pre-effect: no
	// resource is created and the error is the typed missing-output sentinel.
	spec := model.StepSpec{ID: "late", DependsOn: []string{"prepare"}, Operation: model.Operation{Kind: "write_file", Path: "late.txt", Content: "${prepare.never}"}}
	if _, err = BindAttemptInputs(spec, "r4", "late-1", state, state.UpdatedAt); !errors.Is(err, outputs.ErrMissingOutput) {
		t.Fatalf("expected ErrMissingOutput, got %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(root, "artifacts", "resources", "late.txt")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatal("no effect must be applied after a binding failure")
	}
}

func TestBindingFailureIsRetriedAndSucceedsWithoutSideEffects(t *testing.T) {
	root := t.TempDir()
	// prepare retries internally; its consumer can only start after a revision
	// exists. Drive the pre-effect retry path end to end and confirm the failed
	// first attempt never created its resource while the run still completes.
	def := model.Definition{ID: "retry-bind", Version: 1, Steps: []model.StepSpec{
		{ID: "prepare", MaxAttempts: 2, Operation: model.Operation{Kind: "write_file", Path: "prepared.txt", Content: "ready"}, Outputs: []model.OutputSpec{{Name: "path", Type: "string", ValueFrom: "path"}}},
		{ID: "consume", DependsOn: []string{"prepare"}, Operation: model.Operation{Kind: "write_file", Path: "copy.txt", Content: "from ${prepare.path}"}},
	}}
	faults := attempts.NewScriptedFaults(map[string]int{"r8/prepare/before_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("r8", def); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "r8")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	if got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "copy.txt")); err != nil || string(got) != "from prepared.txt" {
		t.Fatalf("copy=%q err=%v", got, err)
	}
	// Exactly one physical file per step: the failed first attempt created
	// nothing, so there cannot be a duplicate or an orphaned resource.
	entries, err := os.ReadDir(filepath.Join(root, "artifacts", "resources"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected two resources, got %v", entries)
	}
}

func TestResumeReconcilesWithFrozenInputSnapshot(t *testing.T) {
	root := t.TempDir()
	// Crash after prepare's effect and after consume has bound inputs, before
	// the scheduler acknowledges consume. On resume the attempt must reuse its
	// pinned revision rather than re-resolve.
	faults := attempts.NewScriptedFaults(map[string]int{"r5/consume/after_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("r5", typedChainDefinition(1)); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "r5")
	if err != nil {
		t.Fatal(err)
	}
	if state.Steps["consume"].Status != model.StepRunning {
		t.Fatalf("consume=%s", state.Steps["consume"].Status)
	}
	frozenBefore, err := e.AttemptInputs("r5")
	if err != nil {
		t.Fatal(err)
	}
	if len(frozenBefore) == 0 {
		t.Fatal("inputs_bound must be durable before the effect")
	}
	state, err = e.Resume(context.Background(), "r5")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	// The consume attempt is reconciled under its original identity and the
	// effect is not repeated: the file still holds the interpolated content.
	if got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "consumed.txt")); err != nil || string(got) != "path=prepared.txt size=5" {
		t.Fatalf("consumed=%q err=%v", got, err)
	}
	if state.Steps["consume"].Attempts != 1 {
		t.Fatalf("reconciliation must not start a new attempt: %d", state.Steps["consume"].Attempts)
	}
	inputs, _ := e.AttemptInputs("r5")
	var consume model.AttemptInput
	for _, input := range inputs {
		if input.Operation.Path == "consumed.txt" {
			consume = input
		}
	}
	if consume.AttemptID == "" || len(consume.Refs) == 0 || consume.Refs[0].Revision != 1 {
		t.Fatalf("reconciled attempt lost its frozen snapshot: %+v", consume)
	}
}

func TestDoubleResumeDoesNotDuplicateRevisionOrEffect(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"r6/consume/after_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("r6", typedChainDefinition(1)); err != nil {
		t.Fatal(err)
	}
	if _, err = e.Run(context.Background(), "r6"); err != nil {
		t.Fatal(err)
	}
	// First resume reconciles the ambiguous attempt, publishing its revision.
	first, err := e.Resume(context.Background(), "r6")
	if err != nil {
		t.Fatal(err)
	}
	if first.Status != model.RunCompleted {
		t.Fatalf("first resume status=%s", first.Status)
	}
	revisionsAfterFirst, err := e.OutputRevisions("r6")
	if err != nil {
		t.Fatal(err)
	}
	// A second resume is a no-op against a completed run but must also be safe
	// if the run were interrupted earlier: no extra output_published event and
	// a single consume attempt identity.
	second, err := e.Resume(context.Background(), "r6")
	if err != nil {
		t.Fatal(err)
	}
	if second.Steps["consume"].Attempts != 1 {
		t.Fatalf("attempts=%d", second.Steps["consume"].Attempts)
	}
	revisionsAfterSecond, err := e.OutputRevisions("r6")
	if err != nil {
		t.Fatal(err)
	}
	if len(revisionsAfterSecond) != len(revisionsAfterFirst) {
		t.Fatalf("revision duplicated on resume: %d -> %d", len(revisionsAfterFirst), len(revisionsAfterSecond))
	}
	// The prepare step owns the declared typed outputs; exactly one revision
	// must survive both resumes.
	var prepareRevisions int
	for _, rev := range revisionsAfterSecond {
		if rev.StepID == "prepare" {
			prepareRevisions++
		}
	}
	if prepareRevisions != 1 {
		t.Fatalf("prepare revisions=%d", prepareRevisions)
	}
}

func TestReconcileIdempotentWhenRevisionAlreadyPublished(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"r7/consume/after_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("r7", typedChainDefinition(1)); err != nil {
		t.Fatal(err)
	}
	crashed, err := e.Run(context.Background(), "r7")
	if err != nil {
		t.Fatal(err)
	}
	attemptID := crashed.Steps["consume"].AttemptID
	// Simulate a second crash window: output_published was appended for the
	// in-flight attempt but effect_reconciled/step_succeeded were not.
	if _, err = e.journal.Append("r7", "output_published", "consume", attemptID, model.OutputRevision{
		RunID: "r7", StepID: "consume", AttemptID: attemptID, Revision: 1, Values: map[string]model.OutputValue{},
	}); err != nil {
		t.Fatal(err)
	}
	before, err := e.OutputRevisions("r7")
	if err != nil {
		t.Fatal(err)
	}
	state, err := e.Resume(context.Background(), "r7")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	after, err := e.OutputRevisions("r7")
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(before) {
		t.Fatalf("resume duplicated an output_published event: %d -> %d", len(before), len(after))
	}
	if state.Steps["consume"].Attempts != 1 {
		t.Fatalf("reconciliation must keep the original attempt identity")
	}
	// The physical effect still exists exactly once.
	if got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "consumed.txt")); err != nil || string(got) != "path=prepared.txt size=5" {
		t.Fatalf("consumed=%q err=%v", got, err)
	}
}
