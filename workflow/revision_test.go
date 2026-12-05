package workflow

import (
	"errors"
	"testing"

	"opgraph/model"
)

func baseRevision() model.Definition {
	return model.Definition{ID: "demo", Version: 1, Steps: []model.StepSpec{
		{ID: "prepare", Operation: model.Operation{Kind: "write_file", Path: "prepared.txt", Content: "ready"}},
		{ID: "publish", DependsOn: []string{"prepare"}, Operation: model.Operation{Kind: "append_file", Path: "ledger.txt", Content: "published\n"}},
		{ID: "receipt", DependsOn: []string{"publish"}, Operation: model.Operation{Kind: "synthesize", Content: "receipt-1"}},
	}}
}

func renamedRevision() model.Definition {
	def := baseRevision()
	def.Version = 2
	def.Steps[0].ID = "prep"
	def.Steps[1].ID = "ship"
	def.Steps[1].DependsOn = []string{"prep"}
	def.Steps[2].DependsOn = []string{"ship"}
	return def
}

func TestEffectiveRevisionMapCompletesIdentityMappings(t *testing.T) {
	oldDef := baseRevision()
	newDef := renamedRevision()
	rev := model.RevisionMap{FromVersion: 1, ToVersion: 2, Steps: map[string]string{"prepare": "prep", "publish": "ship"}}
	mapping, err := EffectiveRevisionMap(oldDef, newDef, rev)
	if err != nil {
		t.Fatal(err)
	}
	if mapping["prepare"] != "prep" || mapping["publish"] != "ship" {
		t.Fatalf("rename mapping wrong: %v", mapping)
	}
	// receipt keeps its identity automatically
	if mapping["receipt"] != "receipt" {
		t.Fatalf("identity mapping missing: %v", mapping)
	}
}

func TestEffectiveRevisionMapRejectsBadVersionsAndTargets(t *testing.T) {
	oldDef := baseRevision()
	newDef := renamedRevision()
	if _, err := EffectiveRevisionMap(oldDef, newDef, model.RevisionMap{FromVersion: 2, ToVersion: 3, Steps: map[string]string{}}); !errors.Is(err, ErrRevisionVersion) {
		t.Fatalf("version check: %v", err)
	}
	if _, err := EffectiveRevisionMap(oldDef, newDef, model.RevisionMap{FromVersion: 1, ToVersion: 2, Steps: map[string]string{"prepare": "ghost"}}); !errors.Is(err, ErrRevisionTarget) {
		t.Fatalf("target check: %v", err)
	}
	if _, err := EffectiveRevisionMap(oldDef, newDef, model.RevisionMap{FromVersion: 1, ToVersion: 2, Steps: map[string]string{"prepare": "prep", "publish": "prep"}}); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("conflict check: %v", err)
	}
}

func TestCheckRevisionAllowsCompatibleRenameWithEffects(t *testing.T) {
	oldGraph, err := Build(baseRevision())
	if err != nil {
		t.Fatal(err)
	}
	newDef := renamedRevision()
	newGraph, err := Build(newDef)
	if err != nil {
		t.Fatal(err)
	}
	mapping, err := EffectiveRevisionMap(baseRevision(), newDef, model.RevisionMap{FromVersion: 1, ToVersion: 2, Steps: map[string]string{"prepare": "prep", "publish": "ship"}})
	if err != nil {
		t.Fatal(err)
	}
	events := map[string]bool{"prepare": true, "publish": true}
	if err := CheckRevision(oldGraph, newGraph, mapping, events); err != nil {
		t.Fatalf("compatible rename rejected: %v", err)
	}
}

func TestCheckRevisionRejectsOperationChangeAfterEffect(t *testing.T) {
	oldGraph, _ := Build(baseRevision())
	newDef := renamedRevision()
	// Change the operation of the renamed step that already produced an effect.
	newDef.Steps[0].Operation = model.Operation{Kind: "write_file", Path: "prepared.txt", Content: "different"}
	newGraph, _ := Build(newDef)
	mapping, _ := EffectiveRevisionMap(baseRevision(), newDef, model.RevisionMap{FromVersion: 1, ToVersion: 2, Steps: map[string]string{"prepare": "prep", "publish": "ship"}})
	err := CheckRevision(oldGraph, newGraph, mapping, map[string]bool{"prepare": true})
	var incompatible *IncompatibleRevision
	if !errors.As(err, &incompatible) {
		t.Fatalf("expected IncompatibleRevision, got %v", err)
	}
	if len(incompatible.Rejects) != 1 || incompatible.Rejects[0].NewID != "prep" {
		t.Fatalf("rejects=%v", incompatible.Rejects)
	}
}

func TestCheckRevisionRejectsDependencyChangeAfterEffect(t *testing.T) {
	oldGraph, _ := Build(baseRevision())
	// New revision is still a valid graph, but the renamed "ship" step gains an
	// extra dependency whose contract differs from what ran in v1.
	newDef := model.Definition{ID: "demo", Version: 2, Steps: []model.StepSpec{
		{ID: "prep", Operation: model.Operation{Kind: "write_file", Path: "prepared.txt", Content: "ready"}},
		{ID: "ship", DependsOn: []string{"prep", "receipt"}, Operation: model.Operation{Kind: "append_file", Path: "ledger.txt", Content: "published\n"}},
		{ID: "receipt", DependsOn: []string{"prep"}, Operation: model.Operation{Kind: "synthesize", Content: "receipt-1"}},
	}}
	newGraph, err := Build(newDef)
	if err != nil {
		t.Fatal(err)
	}
	mapping, _ := EffectiveRevisionMap(baseRevision(), newDef, model.RevisionMap{FromVersion: 1, ToVersion: 2, Steps: map[string]string{"prepare": "prep", "publish": "ship"}})
	err = CheckRevision(oldGraph, newGraph, mapping, map[string]bool{"publish": true})
	var incompatible *IncompatibleRevision
	if !errors.As(err, &incompatible) {
		t.Fatalf("expected IncompatibleRevision, got %v", err)
	}
}

func TestCheckRevisionIgnoresChangesOnPendingSteps(t *testing.T) {
	oldGraph, _ := Build(baseRevision())
	newDef := renamedRevision()
	// receipt never ran: its operation may change freely.
	newDef.Steps[2].Operation = model.Operation{Kind: "synthesize", Content: "receipt-2"}
	newGraph, _ := Build(newDef)
	mapping, _ := EffectiveRevisionMap(baseRevision(), newDef, model.RevisionMap{FromVersion: 1, ToVersion: 2, Steps: map[string]string{"prepare": "prep", "publish": "ship"}})
	if err := CheckRevision(oldGraph, newGraph, mapping, map[string]bool{"prepare": true}); err != nil {
		t.Fatalf("pending step change rejected: %v", err)
	}
}

func TestCheckRevisionRejectsRemovingStepWithEvents(t *testing.T) {
	oldGraph, _ := Build(baseRevision())
	newDef := renamedRevision()
	// Drop receipt after it had events.
	newDef.Steps = newDef.Steps[:2]
	newGraph, _ := Build(newDef)
	mapping, _ := EffectiveRevisionMap(baseRevision(), newDef, model.RevisionMap{FromVersion: 1, ToVersion: 2, Steps: map[string]string{"prepare": "prep", "publish": "ship", "receipt": ""}})
	err := CheckRevision(oldGraph, newGraph, mapping, map[string]bool{"receipt": true})
	var incompatible *IncompatibleRevision
	if !errors.As(err, &incompatible) {
		t.Fatalf("expected IncompatibleRevision, got %v", err)
	}
}

func TestComposeAliasChainFollowsMultipleMigrations(t *testing.T) {
	first := map[string]string{"prepare": "prep", "publish": "ship", "receipt": "receipt"}
	second := map[string]string{"prep": "preparation", "ship": "ship"}
	composed := ComposeAliasChain(first, second)
	if composed["prepare"] != "preparation" {
		t.Fatalf("chain did not follow rename: %v", composed)
	}
	if composed["publish"] != "ship" || composed["receipt"] != "receipt" {
		t.Fatalf("identity chain wrong: %v", composed)
	}
}
