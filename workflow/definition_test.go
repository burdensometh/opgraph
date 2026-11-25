package workflow

import (
	"errors"
	"testing"

	"opgraph/model"
)

func TestBuildOrdersGraphDeterministically(t *testing.T) {
	def := model.Definition{ID: "demo", Version: 1, Steps: []model.StepSpec{
		{ID: "c", DependsOn: []string{"a", "b"}, Operation: model.Operation{Kind: "synthesize", Content: "c"}},
		{ID: "b", Operation: model.Operation{Kind: "synthesize", Content: "b"}},
		{ID: "a", Operation: model.Operation{Kind: "synthesize", Content: "a"}},
	}}
	g, err := Build(def)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"a", "b", "c"}
	got := g.Topological()
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("order %v, want %v", got, want)
		}
	}
	anc := g.Ancestors("c")
	if !anc["a"] || !anc["b"] {
		t.Fatalf("ancestors=%v", anc)
	}
}

func TestBuildRejectsCycleAndMissingDependency(t *testing.T) {
	cycle := model.Definition{ID: "cycle", Version: 1, Steps: []model.StepSpec{
		{ID: "a", DependsOn: []string{"b"}, Operation: model.Operation{Kind: "synthesize", Content: "a"}},
		{ID: "b", DependsOn: []string{"a"}, Operation: model.Operation{Kind: "synthesize", Content: "b"}},
	}}
	_, err := Build(cycle)
	if !errors.Is(err, ErrCycle) {
		t.Fatalf("got %v", err)
	}
	missing := model.Definition{ID: "missing", Version: 1, Steps: []model.StepSpec{{ID: "a", DependsOn: []string{"x"}, Operation: model.Operation{Kind: "synthesize", Content: "a"}}}}
	_, err = Build(missing)
	if !errors.Is(err, ErrMissingDep) {
		t.Fatalf("got %v", err)
	}
}
