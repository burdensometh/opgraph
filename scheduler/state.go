package scheduler

import (
	"encoding/json"
	"fmt"
	"time"

	"opgraph/model"
	"opgraph/recovery"
	"opgraph/workflow"
)

type createdData struct {
	DefinitionID   string `json:"definition_id"`
	DefinitionHash string `json:"definition_hash"`
}

type subgraphStartedData struct {
	ChildRunID string `json:"child_run_id"`
}

type subgraphReducedData struct {
	ChildRunID  string                    `json:"child_run_id"`
	ChildStatus model.RunStatus           `json:"child_status"`
	Exports     []model.ArtifactReference `json:"exports,omitempty"`
	Error       string                    `json:"error,omitempty"`
}

type subgraphCompensationData struct {
	ChildRunID string `json:"child_run_id"`
	Outcome    string `json:"outcome,omitempty"`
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
		case "inputs_resolved":
			step := state.Steps[event.StepID]
			var resolved map[string]string
			if err := json.Unmarshal(event.Data, &resolved); err != nil {
				return nil, err
			}
			step.ResolvedInputs = resolved
		case "subgraph_started":
			step := state.Steps[event.StepID]
			var data subgraphStartedData
			if err := json.Unmarshal(event.Data, &data); err != nil {
				return nil, err
			}
			step.ChildRunID = data.ChildRunID
		case "subgraph_reduced":
			step := state.Steps[event.StepID]
			var data subgraphReducedData
			if err := json.Unmarshal(event.Data, &data); err != nil {
				return nil, err
			}
			step.ChildRunID = data.ChildRunID
			step.Exports = data.Exports
			if data.ChildStatus == model.RunCompleted {
				step.Status = model.StepSucceeded
				step.Error = ""
			} else {
				step.Status = model.StepFailed
				step.Error = data.Error
			}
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
		case "subgraph_compensation_started":
			state.Steps[event.StepID].Status = model.StepCompensating
		case "subgraph_compensation_completed":
			state.Steps[event.StepID].Status = model.StepCompensated
		case "subgraph_compensation_manual":
			state.Steps[event.StepID].Status, state.Status = model.StepManual, model.RunManual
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
	return state, nil
}
