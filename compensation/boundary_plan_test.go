package compensation_test

import (
	"reflect"
	"testing"

	"opgraph/compensation"
	"opgraph/model"
	"opgraph/workflow"
)

func TestPlanCutsAtDurableBoundaryClosure(t *testing.T) {
	def := model.Definition{ID: "p", Version: 1, Steps: []model.StepSpec{
		{ID: "a", Operation: model.Operation{Kind: "write_file", Path: "a", Content: "a"}},
		{ID: "b", DependsOn: []string{"a"}, CommitBoundary: true, Operation: model.Operation{Kind: "write_file", Path: "b", Content: "b"}},
		{ID: "c", DependsOn: []string{"b"}, Operation: model.Operation{Kind: "write_file", Path: "c", Content: "c"}},
		{ID: "d", DependsOn: []string{"c"}, Operation: model.Operation{Kind: "write_file", Path: "d", Content: "d"}},
		{ID: "indep", Operation: model.Operation{Kind: "write_file", Path: "i", Content: "i"}},
	}}
	g, err := workflow.Build(def)
	if err != nil {
		t.Fatal(err)
	}
	binding := func(step string) *model.Binding {
		return &model.Binding{RunID: "r", StepID: step, AttemptID: "a-" + step, Digest: "d-" + step, Mode: model.CompensateDelete}
	}
	state := &model.RunState{
		ID:                  "r",
		Status:              model.RunCompensating,
		CommittedBoundaries: []string{"b"},
		Steps: map[string]*model.StepState{
			"a":     {ID: "a", Status: model.StepSucceeded, AttemptID: "a-a", Binding: binding("a")},
			"b":     {ID: "b", Status: model.StepSucceeded, AttemptID: "a-b", Binding: binding("b")},
			"c":     {ID: "c", Status: model.StepSucceeded, AttemptID: "a-c", Binding: binding("c")},
			"d":     {ID: "d", Status: model.StepFailed, AttemptID: "a-d", Binding: binding("d")},
			"indep": {ID: "indep", Status: model.StepSucceeded, AttemptID: "a-i", Binding: binding("indep")},
		},
	}

	// Failure at d: ancestor closure is {a,b,c,d}; boundary b protects {a,b}.
	// d carries a binding (effect applied before the failure was acknowledged),
	// so the segment plan is reverse-topo [d, c].
	got := compensation.Plan(g, state, "d")
	want := []string{"d", "c"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Plan=%v want %v", got, want)
	}

	// Without any durable boundary the historical behavior is unchanged:
	// the full succeeded/failed ancestor closure is planned.
	state.CommittedBoundaries = nil
	got = compensation.Plan(g, state, "d")
	want = []string{"d", "c", "b", "a"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("unbounded Plan=%v want %v", got, want)
	}

	// An independent succeeded branch is never part of the ancestor closure.
	for _, id := range got {
		if id == "indep" {
			t.Fatalf("independent branch must not be compensated: %v", got)
		}
	}
}

func TestCommittedClosureUnionOfBoundaries(t *testing.T) {
	def := model.Definition{ID: "p2", Version: 1, Steps: []model.StepSpec{
		{ID: "shared", Operation: model.Operation{Kind: "synthesize", Content: "s"}},
		{ID: "b1", DependsOn: []string{"shared"}, CommitBoundary: true, Operation: model.Operation{Kind: "synthesize", Content: "b1"}},
		{ID: "b2", DependsOn: []string{"shared"}, CommitBoundary: true, Operation: model.Operation{Kind: "synthesize", Content: "b2"}},
		{ID: "next", DependsOn: []string{"b2"}, Operation: model.Operation{Kind: "synthesize", Content: "n"}},
	}}
	g, err := workflow.Build(def)
	if err != nil {
		t.Fatal(err)
	}
	state := &model.RunState{CommittedBoundaries: []string{"b1", "b2"}, Steps: map[string]*model.StepState{}}
	closure := compensation.CommittedClosure(g, state)
	for _, id := range []string{"shared", "b1", "b2"} {
		if !closure[id] {
			t.Fatalf("expected %s in committed closure %v", id, closure)
		}
	}
	if closure["next"] {
		t.Fatalf("post-boundary step must not be protected: %v", closure)
	}
}
