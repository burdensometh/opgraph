package scheduler

import (
	"errors"
	"testing"
	"time"

	"opgraph/model"
	"opgraph/outputs"
)

func stateWithRevision(runID, stepID, attemptID string, revision int, values map[string]model.OutputValue) *model.RunState {
	rev := model.OutputRevision{RunID: runID, StepID: stepID, AttemptID: attemptID, Revision: revision, Values: values, Digest: "rev-digest"}
	return &model.RunState{
		ID: runID,
		Steps: map[string]*model.StepState{
			stepID: {ID: stepID, Status: model.StepSucceeded, Output: &rev, Inputs: map[string]model.AttemptInput{}},
		},
	}
}

func TestBindAttemptInputsInterpolatesAndPinsRevision(t *testing.T) {
	state := stateWithRevision("r1", "prepare", "prep-1", 1, map[string]model.OutputValue{
		"path": {Type: model.OutputString, String: "prepared.txt"},
		"size": {Type: model.OutputInteger, Integer: 5},
	})
	spec := model.StepSpec{ID: "consume", DependsOn: []string{"prepare"}, Operation: model.Operation{
		Kind:    "write_file",
		Path:    "copy-${prepare.path}",
		Content: "size=${prepare.size}",
		Inputs:  map[string]string{"note": "${prepare.size} bytes in ${prepare.path}"},
	}}
	input, err := BindAttemptInputs(spec, "r1", "consume-1", state, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if input.Operation.Path != "copy-prepared.txt" {
		t.Fatalf("path=%q", input.Operation.Path)
	}
	if input.Operation.Content != "size=5" {
		t.Fatalf("content=%q", input.Operation.Content)
	}
	if input.Operation.Inputs["note"] != "5 bytes in prepared.txt" {
		t.Fatalf("note=%q", input.Operation.Inputs["note"])
	}
	if len(input.Refs) != 2 {
		t.Fatalf("refs=%+v", input.Refs)
	}
	for _, ref := range input.Refs {
		if ref.RunID != "r1" || ref.AttemptID != "prep-1" || ref.Revision != 1 || ref.ValueDigest == "" {
			t.Fatalf("pin not bound to revision: %+v", ref)
		}
	}
	if input.Values["prepare.size"] != "5" || input.Values["prepare.path"] != "prepared.txt" {
		t.Fatalf("values=%+v", input.Values)
	}
}

func TestBindFailsOnMissingOutputBeforeEffect(t *testing.T) {
	state := stateWithRevision("r1", "prepare", "prep-1", 1, map[string]model.OutputValue{"path": {Type: model.OutputString, String: "x"}})
	spec := model.StepSpec{ID: "consume", DependsOn: []string{"prepare"}, Operation: model.Operation{Kind: "write_file", Path: "${prepare.absent}", Content: "x"}}
	_, err := BindAttemptInputs(spec, "r1", "consume-1", state, time.Now())
	var bindErr *BindInputsError
	if !errors.As(err, &bindErr) || !errors.Is(err, outputs.ErrMissingOutput) {
		t.Fatalf("got %v", err)
	}
}

func TestVerifyFrozenInputKeepsOldRevisionAndDetectsTamper(t *testing.T) {
	values := map[string]model.OutputValue{"path": {Type: model.OutputString, String: "prepared.txt"}}
	state := stateWithRevision("r1", "prepare", "prep-2", 2, values)
	oldDigest, _ := outputs.ValueDigest(model.OutputValue{Type: model.OutputString, String: "prepared.txt"})
	frozen := model.AttemptInput{
		AttemptID: "consume-1",
		Refs: []model.InputRef{{
			RunID: "r1", StepID: "prepare", Output: "path", AttemptID: "prep-1", Revision: 1,
			Type: model.OutputString, ValueDigest: oldDigest,
		}},
	}
	// The current catalogue happens to hold identical content: the frozen
	// pin still explains that the attempt read revision 1, and verification
	// passes because the digest still matches.
	if err := VerifyFrozenInput("r1", frozen, state); err != nil {
		t.Fatalf("identical content should verify: %v", err)
	}
	// After the upstream publishes a genuinely new value, the old snapshot
	// must fail verification rather than silently adopting revision 2.
	changed := stateWithRevision("r1", "prepare", "prep-2", 2, map[string]model.OutputValue{"path": {Type: model.OutputString, String: "changed.txt"}})
	if err := VerifyFrozenInput("r1", frozen, changed); !errors.Is(err, outputs.ErrTypeMismatch) {
		t.Fatalf("changed upstream: got %v", err)
	}
	// A snapshot naming another run is rejected even if digests match.
	foreign := frozen
	foreign.Refs[0].RunID = "other-run"
	if err := VerifyFrozenInput("r1", foreign, state); !errors.Is(err, outputs.ErrCrossRunReference) {
		t.Fatalf("cross-run snapshot: got %v", err)
	}
}
