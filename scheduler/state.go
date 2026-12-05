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

func project(runID string, g *workflow.Graph, events []recovery.Event, definitionHash string) (*model.RunState, error) {
	now := time.Now().UTC()
	state := &model.RunState{ID: runID, DefinitionID: g.Definition.ID, DefinitionHash: definitionHash, Status: model.RunPending, Steps: map[string]*model.StepState{}, CreatedAt: now, UpdatedAt: now}
	for _, spec := range g.Definition.Steps {
		state.Steps[spec.ID] = &model.StepState{ID: spec.ID, Status: model.StepPending, Inputs: map[string]model.AttemptInput{}}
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
			step.Attempts++
		case "inputs_bound":
			step := state.Steps[event.StepID]
			if step == nil {
				return nil, fmt.Errorf("event references unknown step %s", event.StepID)
			}
			var input model.AttemptInput
			if err := json.Unmarshal(event.Data, &input); err != nil {
				return nil, err
			}
			if input.AttemptID != event.AttemptID {
				return nil, fmt.Errorf("inputs_bound attempt mismatch on step %s", event.StepID)
			}
			if step.Inputs == nil {
				step.Inputs = map[string]model.AttemptInput{}
			}
			step.Inputs[event.AttemptID] = input
		case "output_published":
			step := state.Steps[event.StepID]
			if step == nil {
				return nil, fmt.Errorf("event references unknown step %s", event.StepID)
			}
			var revision model.OutputRevision
			if err := json.Unmarshal(event.Data, &revision); err != nil {
				return nil, err
			}
			if revision.AttemptID != event.AttemptID {
				return nil, fmt.Errorf("output_published attempt mismatch on step %s", event.StepID)
			}
			step.Output = &revision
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
