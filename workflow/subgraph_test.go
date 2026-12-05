package workflow

import (
	"errors"
	"testing"

	"opgraph/model"
)

func childDef() model.Definition {
	return model.Definition{ID: "child", Version: 1, Steps: []model.StepSpec{
		{ID: "c1", Operation: model.Operation{Kind: "write_file", Path: "c1.txt", Content: "c1"}},
		{ID: "c2", DependsOn: []string{"c1"}, Operation: model.Operation{Kind: "synthesize", Content: "c2"}},
	}}
}

func parentWithSubgraph(policy string) model.Definition {
	return model.Definition{ID: "parent", Version: 1, Steps: []model.StepSpec{
		{
			ID:        "nested",
			Operation: model.Operation{Kind: "subgraph"},
			Subgraph: &model.SubgraphSpec{
				Definition:    childDef(),
				FailurePolicy: policy,
				Exports:       []model.SubgraphExport{{Name: "report", FromStep: "c1"}},
			},
		},
		{
			ID:        "consume",
			DependsOn: []string{"nested"},
			Operation: model.Operation{Kind: "synthesize", Content: "uses", Inputs: map[string]string{"report": "ref:nested.report"}},
		},
	}}
}

func TestBuildAcceptsNestedSubgraphAndResolvesReference(t *testing.T) {
	g, err := Build(parentWithSubgraph(model.SubgraphPolicyInternal))
	if err != nil {
		t.Fatal(err)
	}
	spec, ok := g.Step("nested")
	if !ok || spec.Subgraph == nil || spec.Subgraph.Definition.ID != "child" {
		t.Fatalf("subgraph step not retained: %+v", spec)
	}
	ref, ok := ParseReference("ref:nested.report")
	if !ok || ref.StepID != "nested" || ref.Export != "report" {
		t.Fatalf("reference parse failed: %+v ok=%v", ref, ok)
	}
}

func TestBuildRejectsNestedRecursionCycle(t *testing.T) {
	// The child carries the same definition identity as its parent graph, so
	// invoking it re-enters an active ancestor and must be rejected.
	inner := model.Definition{ID: "loop", Version: 1, Steps: []model.StepSpec{
		{
			ID:        "again",
			Operation: model.Operation{Kind: "subgraph"},
			Subgraph: &model.SubgraphSpec{
				Definition: model.Definition{ID: "loop", Version: 1, Steps: []model.StepSpec{
					{ID: "leaf", Operation: model.Operation{Kind: "synthesize", Content: "leaf"}},
				}},
			},
		},
	}}
	_, err := Build(inner)
	if !errors.Is(err, ErrNestedCycle) {
		t.Fatalf("got %v, want ErrNestedCycle", err)
	}
}

func TestBuildAllowsSameDefinitionAsSiblings(t *testing.T) {
	shared := model.Definition{ID: "shared", Version: 1, Steps: []model.StepSpec{
		{ID: "leaf", Operation: model.Operation{Kind: "synthesize", Content: "leaf"}},
	}}
	parent := model.Definition{ID: "parent", Version: 1, Steps: []model.StepSpec{
		{ID: "a", Operation: model.Operation{Kind: "subgraph"}, Subgraph: &model.SubgraphSpec{Definition: shared}},
		{ID: "b", Operation: model.Operation{Kind: "subgraph"}, Subgraph: &model.SubgraphSpec{Definition: shared}},
	}}
	if _, err := Build(parent); err != nil {
		t.Fatalf("sibling subgraphs sharing a definition were rejected: %v", err)
	}
}

func TestBuildRejectsCrossLayerDependency(t *testing.T) {
	def := model.Definition{ID: "parent", Version: 1, Steps: []model.StepSpec{
		{
			ID:        "nested",
			Operation: model.Operation{Kind: "subgraph"},
			Subgraph:  &model.SubgraphSpec{Definition: childDef()},
		},
		{
			// c1 lives inside the child graph; a parent step may not depend on it.
			ID:        "leak",
			DependsOn: []string{"c1"},
			Operation: model.Operation{Kind: "synthesize", Content: "leak"},
		},
	}}
	_, err := Build(def)
	if !errors.Is(err, ErrMissingDep) {
		t.Fatalf("got %v, want ErrMissingDep", err)
	}
}

func TestBuildRejectsDanglingReference(t *testing.T) {
	def := parentWithSubgraph(model.SubgraphPolicyInternal)
	def.Steps[1].Operation.Inputs["report"] = "ref:nested.unknown"
	_, err := Build(def)
	if !errors.Is(err, ErrInvalidReference) {
		t.Fatalf("got %v, want ErrInvalidReference", err)
	}
}

func TestBuildRejectsReferenceWithoutDependency(t *testing.T) {
	def := parentWithSubgraph(model.SubgraphPolicyInternal)
	def.Steps[1].DependsOn = nil
	_, err := Build(def)
	if !errors.Is(err, ErrInvalidReference) {
		t.Fatalf("got %v, want ErrInvalidReference", err)
	}
}

func TestBuildRejectsReferenceToNonSubgraphStep(t *testing.T) {
	def := model.Definition{ID: "parent", Version: 1, Steps: []model.StepSpec{
		{ID: "plain", Operation: model.Operation{Kind: "synthesize", Content: "plain"}},
		{ID: "use", DependsOn: []string{"plain"}, Operation: model.Operation{Kind: "synthesize", Content: "use", Inputs: map[string]string{"x": "ref:plain.x"}}},
	}}
	_, err := Build(def)
	if !errors.Is(err, ErrInvalidReference) {
		t.Fatalf("got %v, want ErrInvalidReference", err)
	}
}

func TestBuildRejectsUnknownFailurePolicyAndBadExport(t *testing.T) {
	def := parentWithSubgraph("rollback_everywhere")
	_, err := Build(def)
	if !errors.Is(err, ErrUnsupportedPolicy) {
		t.Fatalf("got %v, want ErrUnsupportedPolicy", err)
	}
	bad := parentWithSubgraph(model.SubgraphPolicyInternal)
	bad.Steps[0].Subgraph.Exports[0].FromStep = "ghost"
	_, err = Build(bad)
	if !errors.Is(err, ErrInvalidExport) {
		t.Fatalf("got %v, want ErrInvalidExport", err)
	}
}

func TestBuildRejectsSubgraphWithoutSpec(t *testing.T) {
	def := model.Definition{ID: "parent", Version: 1, Steps: []model.StepSpec{
		{ID: "nested", Operation: model.Operation{Kind: "subgraph"}},
	}}
	_, err := Build(def)
	if !errors.Is(err, ErrInvalidSubgraph) {
		t.Fatalf("got %v, want ErrInvalidSubgraph", err)
	}
}
