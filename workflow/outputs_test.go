package workflow

import (
	"errors"
	"strings"
	"testing"

	"opgraph/model"
)

func outputDefinition(refs model.Operation, extra ...model.StepSpec) model.Definition {
	steps := []model.StepSpec{
		{ID: "prepare", Operation: model.Operation{Kind: "write_file", Path: "prepared.txt", Content: "ready"}, Outputs: []model.OutputSpec{
			{Name: "path", Type: model.OutputString, ValueFrom: "path"},
			{Name: "size", Type: model.OutputInteger, ValueFrom: "size"},
		}},
		{ID: "consume", DependsOn: []string{"prepare"}, Operation: refs},
	}
	steps = append(steps, extra...)
	return model.Definition{ID: "outputs-demo", Version: 1, Steps: steps}
}

func TestBuildAcceptsTypedOutputsAndReferences(t *testing.T) {
	def := outputDefinition(model.Operation{Kind: "write_file", Path: "copy-${prepare.path}", Content: "${prepare.size}"})
	if _, err := Build(def); err != nil {
		t.Fatal(err)
	}
}

func TestBuildRejectsUnknownSelectorTypePair(t *testing.T) {
	def := model.Definition{ID: "bad", Version: 1, Steps: []model.StepSpec{
		{ID: "a", Operation: model.Operation{Kind: "write_file", Path: "a.txt", Content: "x"}, Outputs: []model.OutputSpec{{Name: "size", Type: model.OutputString, ValueFrom: "size"}}},
	}}
	_, err := Build(def)
	if !errors.Is(err, ErrInvalidOutput) {
		t.Fatalf("got %v", err)
	}
}

func TestBuildRejectsMissingAndUndeclaredReferences(t *testing.T) {
	missing := outputDefinition(model.Operation{Kind: "write_file", Path: "${ghost.path}", Content: "x"})
	_, err := Build(missing)
	if !errors.Is(err, ErrInvalidReference) {
		t.Fatalf("unknown step ref: got %v", err)
	}
	undeclared := outputDefinition(model.Operation{Kind: "write_file", Path: "${prepare.unknown}", Content: "x"})
	_, err = Build(undeclared)
	if !errors.Is(err, ErrInvalidReference) {
		t.Fatalf("undeclared output: got %v", err)
	}
}

func TestBuildRejectsNonDependencyAndCrossRunReferences(t *testing.T) {
	withSibling := outputDefinition(
		model.Operation{Kind: "write_file", Path: "ok.txt", Content: "x"},
		model.StepSpec{ID: "lonely", Operation: model.Operation{Kind: "write_file", Path: "${prepare.path}", Content: "y"}},
	)
	_, err := Build(withSibling)
	if !errors.Is(err, ErrInvalidReference) || !strings.Contains(err.Error(), "direct dependency") {
		t.Fatalf("non-dependency ref: got %v", err)
	}
	crossRun := outputDefinition(model.Operation{Kind: "write_file", Path: "${other.prepare.path}", Content: "x"})
	_, err = Build(crossRun)
	if !errors.Is(err, ErrInvalidReference) {
		t.Fatalf("cross-run ref should be rejected at definition time: got %v", err)
	}
}

func TestBuildRejectsMalformedInterpolation(t *testing.T) {
	def := outputDefinition(model.Operation{Kind: "write_file", Path: "${prepare.path", Content: "x"})
	if _, err := Build(def); err == nil {
		t.Fatal("expected malformed reference error")
	}
}
