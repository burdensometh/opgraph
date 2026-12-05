package workflow

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"opgraph/model"
)

var (
	ErrRevisionVersion  = errors.New("revision map versions do not match the definitions")
	ErrRevisionTarget   = errors.New("revision map target step is missing from the new definition")
	ErrRevisionConflict = errors.New("two old steps cannot map to the same new step")
)

// Incompatibility explains one rejected revision. The reported step is the new
// definition's step id where that is derivable, otherwise the old id.
type Incompatibility struct {
	StepID string `json:"step_id"`
	Reason string `json:"reason"`
	OldID  string `json:"old_id,omitempty"`
	NewID  string `json:"new_id,omitempty"`
}

func (i Incompatibility) Error() string {
	return fmt.Sprintf("step %s: %s", i.StepID, i.Reason)
}

// IncompatibleRevision aggregates every rejected contract change so callers can
// show the full set instead of fixing one failure per attempt.
type IncompatibleRevision struct {
	From    int               `json:"from_version"`
	To      int               `json:"to_version"`
	Rejects []Incompatibility `json:"rejects"`
}

func (e *IncompatibleRevision) Error() string {
	parts := make([]string, 0, len(e.Rejects))
	for _, r := range e.Rejects {
		parts = append(parts, r.Error())
	}
	return fmt.Sprintf("definition v%d -> v%d incompatible: %s", e.From, e.To, strings.Join(parts, "; "))
}

func (e *IncompatibleRevision) Is(target error) bool {
	_, ok := target.(*IncompatibleRevision)
	return ok
}

// EffectiveRevisionMap completes an explicit revision map with identity
// mappings for every old step that still exists under the same id. It returns
// the full oldID -> newID mapping and validates that every target exists and
// that no two old identities collapse onto the same new identity.
func EffectiveRevisionMap(oldDef, newDef model.Definition, explicit model.RevisionMap) (map[string]string, error) {
	if explicit.FromVersion != oldDef.Version || explicit.ToVersion != newDef.Version {
		return nil, fmt.Errorf("%w: map declares v%d->v%d, definitions are v%d->v%d",
			ErrRevisionVersion, explicit.FromVersion, explicit.ToVersion, oldDef.Version, newDef.Version)
	}
	newIDs := map[string]bool{}
	for _, step := range newDef.Steps {
		newIDs[step.ID] = true
	}
	oldIDs := map[string]bool{}
	effective := map[string]string{}
	for _, step := range oldDef.Steps {
		oldIDs[step.ID] = true
		mapped, declared := explicit.Steps[step.ID]
		switch {
		case declared && mapped == "":
			// Explicit deletion: allowed only while the step never produced
			// effects. The event-driven check enforces that separately.
			effective[step.ID] = ""
		case declared:
			if !newIDs[mapped] {
				return nil, fmt.Errorf("%w: %s -> %s", ErrRevisionTarget, step.ID, mapped)
			}
			effective[step.ID] = mapped
		case newIDs[step.ID]:
			effective[step.ID] = step.ID
		default:
			effective[step.ID] = ""
		}
	}
	for oldID := range explicit.Steps {
		if !oldIDs[oldID] {
			return nil, fmt.Errorf("revision map references unknown old step %s", oldID)
		}
	}
	taken := map[string]string{}
	for oldID, newID := range effective {
		if newID == "" {
			continue
		}
		if other, clash := taken[newID]; clash {
			return nil, fmt.Errorf("%w: %s and %s both -> %s", ErrRevisionConflict, other, oldID, newID)
		}
		taken[newID] = oldID
	}
	return effective, nil
}

// CheckRevision decides whether an old run may continue under the new revision.
// oldStepEvents lists old step ids that already appear in the run journal, so
// the check only constrains contracts that already have observable effects.
// Pending steps may change freely, including being renamed or removed.
func CheckRevision(oldGraph, newGraph *Graph, mapping map[string]string, oldStepEvents map[string]bool) error {
	if oldGraph == nil || newGraph == nil {
		return errors.New("both definition graphs must be built before checking a revision")
	}
	rejects := make([]Incompatibility, 0)
	for oldID, newID := range mapping {
		if !oldStepEvents[oldID] {
			continue
		}
		if newID == "" {
			rejects = append(rejects, Incompatibility{StepID: oldID, OldID: oldID,
				Reason: "step already emitted events but was removed from the new definition"})
			continue
		}
		oldSpec, ok1 := oldGraph.Step(oldID)
		newSpec, ok2 := newGraph.Step(newID)
		if !ok1 || !ok2 {
			rejects = append(rejects, Incompatibility{StepID: newID, OldID: oldID, NewID: newID,
				Reason: "mapped step missing from one of the definitions"})
			continue
		}
		// A renamed identity is compatible. The node contract itself must not
		// change once an effect exists.
		if !operationsEqual(oldSpec.Operation, newSpec.Operation) {
			rejects = append(rejects, Incompatibility{StepID: newID, OldID: oldID, NewID: newID,
				Reason: fmt.Sprintf("operation changed from %q to %q after an effect was produced", oldSpec.Operation.Kind, newSpec.Operation.Kind)})
		}
		if oldSpec.CommitBoundary != newSpec.CommitBoundary {
			rejects = append(rejects, Incompatibility{StepID: newID, OldID: oldID, NewID: newID,
				Reason: "commit boundary changed after an effect was produced"})
		}
		if !depsEqual(oldSpec.DependsOn, oldSpec.CompensationDeps, newSpec.DependsOn, newSpec.CompensationDeps, mapping) {
			rejects = append(rejects, Incompatibility{StepID: newID, OldID: oldID, NewID: newID,
				Reason: "dependency edges changed after an effect was produced"})
		}
	}
	if len(rejects) > 0 {
		sort.Slice(rejects, func(i, j int) bool { return rejects[i].StepID < rejects[j].StepID })
		return &IncompatibleRevision{From: oldGraph.Definition.Version, To: newGraph.Definition.Version, Rejects: rejects}
	}
	return nil
}

// ComposeAliasChain appends one more migration link to an existing old->new
// alias map. Entries that previously pointed at a renamed step follow the new
// link, so every original id resolves to its identity in the latest revision.
func ComposeAliasChain(existing map[string]string, link map[string]string) map[string]string {
	composed := map[string]string{}
	for oldID, current := range existing {
		if next, ok := link[current]; ok {
			composed[oldID] = next
		} else {
			composed[oldID] = current
		}
	}
	for oldID, newID := range link {
		if _, seen := composed[oldID]; !seen {
			composed[oldID] = newID
		}
	}
	return composed
}

func operationsEqual(a, b model.Operation) bool {
	if a.Kind != b.Kind || a.Path != b.Path || a.Content != b.Content {
		return false
	}
	if len(a.Inputs) != len(b.Inputs) {
		return false
	}
	for k, v := range a.Inputs {
		if b.Inputs[k] != v {
			return false
		}
	}
	return true
}

// depsEqual compares dependency edges after translating old ids through the
// mapping, so pure renames of upstream steps do not count as contract changes.
func depsEqual(oldDeps, oldCompDeps, newDeps, newCompDeps []string, mapping map[string]string) bool {
	translate := func(ids []string) []string {
		out := make([]string, 0, len(ids))
		for _, id := range ids {
			if mapped, ok := mapping[id]; ok && mapped != "" {
				out = append(out, mapped)
			} else {
				out = append(out, id)
			}
		}
		sort.Strings(out)
		return out
	}
	return sameSet(translate(oldDeps), translate(newDeps)) && sameSet(translate(oldCompDeps), translate(newCompDeps))
}

func sameSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
