package scheduler

import (
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"opgraph/model"
	"opgraph/recovery"
	"opgraph/workflow"
)

// EventBoundaryCommitted is appended to the hash-chained journal once a commit
// boundary's predecessors and the boundary step itself are durably persisted.
// It is the atomic commit marker: before this event is durable the boundary is
// still part of the active uncommitted segment.
const EventBoundaryCommitted = "boundary_committed"

type createdData struct {
	DefinitionID   string `json:"definition_id"`
	DefinitionHash string `json:"definition_hash"`
}

// boundaryCommitData is the evidence snapshot carried by a boundary marker.
// It records exactly which steps/attempts/digests the commit covers so that
// cross-boundary dependencies retain verifiable product evidence even though
// the committed resources are excluded from later compensation.
type boundaryCommitData struct {
	BoundaryStep    string            `json:"boundary_step"`
	CommittedSteps  []string          `json:"committed_steps"`
	Attempts        map[string]string `json:"attempts,omitempty"`
	ArtifactDigests map[string]string `json:"artifact_digests,omitempty"`
	DefinitionHash  string            `json:"definition_hash,omitempty"`
}

func project(runID string, g *workflow.Graph, events []recovery.Event, definitionHash string) (*model.RunState, error) {
	now := time.Now().UTC()
	state := &model.RunState{ID: runID, DefinitionID: g.Definition.ID, DefinitionHash: definitionHash, Status: model.RunPending, Steps: map[string]*model.StepState{}, CreatedAt: now, UpdatedAt: now}
	for _, spec := range g.Definition.Steps {
		state.Steps[spec.ID] = &model.StepState{ID: spec.ID, Status: model.StepPending}
	}
	for _, event := range events {
		if event.RunID != runID {
			return nil, fmt.Errorf("event belongs to %s", event.RunID)
		}
		state.UpdatedAt = event.At
		switch event.Type {
		case "run_created":
			var data createdData
			if err := json.Unmarshal(event.Data, &data); err != nil {
				return nil, err
			}
			state.DefinitionID, state.DefinitionHash, state.CreatedAt = data.DefinitionID, data.DefinitionHash, event.At
		case "run_started", "run_resumed":
			state.Status = model.RunRunning
		case "step_started":
			step := state.Steps[event.StepID]
			if step == nil {
				return nil, fmt.Errorf("event references unknown step %s", event.StepID)
			}
			step.Status, step.AttemptID, step.Error = model.StepRunning, event.AttemptID, ""
		case "effect_applied", "effect_reconciled":
			step := state.Steps[event.StepID]
			var binding model.Binding
			if err := json.Unmarshal(event.Data, &binding); err != nil {
				return nil, err
			}
			step.Binding, step.AttemptID = &binding, event.AttemptID
		case "step_succeeded":
			state.Steps[event.StepID].Status = model.StepSucceeded
		case "step_failed":
			step := state.Steps[event.StepID]
			step.Status, state.FailureStep = model.StepFailed, event.StepID
			var data struct {
				Error string `json:"error"`
			}
			_ = json.Unmarshal(event.Data, &data)
			step.Error = data.Error
		case "step_skipped":
			state.Steps[event.StepID].Status = model.StepSkipped
		case "run_compensating":
			state.Status = model.RunCompensating
		case "compensation_started":
			state.Steps[event.StepID].Status = model.StepCompensating
		case "compensation_completed":
			state.Steps[event.StepID].Status = model.StepCompensated
		case "compensation_manual":
			state.Steps[event.StepID].Status, state.Status = model.StepManual, model.RunManual
		case EventBoundaryCommitted:
			// The marker is only reachable through a validated hash chain, so a
			// projected marker means the boundary commit is durable. A torn or
			// missing marker never reaches this case.
			state.CommittedBoundaries = append(state.CommittedBoundaries, event.StepID)
		case "run_completed":
			state.Status = model.RunCompleted
		case "run_compensated":
			if state.Status != model.RunManual {
				state.Status = model.RunCompensated
			}
		case "run_failed":
			if state.Status != model.RunManual {
				state.Status = model.RunFailed
			}
		}
	}
	if len(state.CommittedBoundaries) > 0 {
		closure := make(map[string]bool)
		for _, boundaryID := range state.CommittedBoundaries {
			if _, ok := g.Step(boundaryID); !ok {
				continue
			}
			closure[boundaryID] = true
			for ancestor := range g.Ancestors(boundaryID) {
				closure[ancestor] = true
			}
		}
		state.CommittedSteps = make([]string, 0, len(closure))
		for id := range closure {
			state.CommittedSteps = append(state.CommittedSteps, id)
		}
		sort.Strings(state.CommittedSteps)
	}
	return state, nil
}
