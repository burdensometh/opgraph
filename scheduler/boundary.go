package scheduler

import (
	"fmt"

	"opgraph/model"
	"opgraph/workflow"
)

// commitBoundary persists the commit marker for one boundary step.
//
// The boundary becomes effective only when both gates hold against the durable
// journal projection:
//  1. the boundary step itself is projected as succeeded (its attempt receipt
//     and effect evidence were persisted by the executor and the
//     effect_applied/step_succeeded records were fsynced by the journal);
//  2. every transitive predecessor node is projected as succeeded, i.e. its
//     own persistence completed first.
//
// The boundary_committed record is then appended and fsynced by the journal.
// That append is the atomic commit point: once it returns, the boundary is
// durable and the covered closure is excluded from later compensation. If the
// append is interrupted with a torn tail, recovery repairs the tail and this
// routine re-runs the protocol; the boundary is never inferred as committed
// from step success alone.
func (e *Engine) commitBoundary(runID string, g *workflow.Graph, state *model.RunState, boundaryID string) error {
	spec, ok := g.Step(boundaryID)
	if !ok || !spec.CommitBoundary {
		return nil
	}
	for _, committed := range state.CommittedBoundaries {
		if committed == boundaryID {
			return nil
		}
	}
	boundary := state.Steps[boundaryID]
	if boundary == nil {
		return fmt.Errorf("commit boundary %s: step state missing", boundaryID)
	}
	if boundary.Status != model.StepSucceeded {
		return fmt.Errorf("commit boundary %s: not persisted as succeeded (status=%s)", boundaryID, boundary.Status)
	}
	for _, dep := range g.BoundaryClosure(boundaryID) {
		if dep == boundaryID {
			continue
		}
		predecessor := state.Steps[dep]
		if predecessor == nil || predecessor.Status != model.StepSucceeded {
			status := model.StepPending
			if predecessor != nil {
				status = predecessor.Status
			}
			return fmt.Errorf("commit boundary %s: predecessor %s not persisted as succeeded (status=%s)", boundaryID, dep, status)
		}
	}

	committedSteps := g.BoundaryClosure(boundaryID)
	data := boundaryCommitData{
		BoundaryStep:    boundaryID,
		CommittedSteps:  committedSteps,
		Attempts:        map[string]string{},
		ArtifactDigests: map[string]string{},
		DefinitionHash:  state.DefinitionHash,
	}
	for _, stepID := range committedSteps {
		step := state.Steps[stepID]
		if step == nil {
			continue
		}
		if step.AttemptID != "" {
			data.Attempts[stepID] = step.AttemptID
		}
		if step.Binding != nil && step.Binding.Digest != "" {
			data.ArtifactDigests[stepID] = step.Binding.Digest
		}
	}
	if _, err := e.journal.Append(runID, EventBoundaryCommitted, boundaryID, boundary.AttemptID, data); err != nil {
		return fmt.Errorf("persist commit boundary %s: %w", boundaryID, err)
	}
	return nil
}

// sweepBoundaries completes boundary commits left in the window between a
// boundary step's step_succeeded record and its boundary_committed marker
// (process stop, crash or a torn marker append). Boundaries are visited in
// topological order so chained boundaries commit in graph order.
func (e *Engine) sweepBoundaries(runID string, g *workflow.Graph, state *model.RunState) (*model.RunState, error) {
	for _, boundaryID := range g.Boundaries() {
		step := state.Steps[boundaryID]
		if step == nil || step.Status != model.StepSucceeded {
			continue
		}
		already := false
		for _, committed := range state.CommittedBoundaries {
			if committed == boundaryID {
				already = true
				break
			}
		}
		if already {
			continue
		}
		if err := e.commitBoundary(runID, g, state, boundaryID); err != nil {
			return state, err
		}
	}
	if len(g.Boundaries()) == 0 {
		return state, nil
	}
	// Reload so the projection carries the newly durable markers.
	return e.State(runID)
}
