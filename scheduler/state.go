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

type ticketEventData struct {
	TicketID string `json:"ticket_id"`
	Version  int    `json:"version"`
	Reason   string `json:"reason,omitempty"`
}

type runFailedData struct {
	Reason   string `json:"reason"`
	TicketID string `json:"ticket_id,omitempty"`
}

func terminal(status model.RunStatus) bool {
	return status == model.RunCompleted || status == model.RunCompensated || status == model.RunFailed
}

func hasManualSteps(state *model.RunState) bool {
	for _, step := range state.Steps {
		if step.Status == model.StepManual {
			return true
		}
	}
	return false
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
			if !terminal(state.Status) {
				state.Status = model.RunRunning
			}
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
		case "ticket_opened":
			step := state.Steps[event.StepID]
			if step == nil {
				return nil, fmt.Errorf("event references unknown step %s", event.StepID)
			}
			step.Status, state.Status = model.StepManual, model.RunManual
		case "ticket_confirmed":
			step := state.Steps[event.StepID]
			if step == nil {
				return nil, fmt.Errorf("event references unknown step %s", event.StepID)
			}
			step.Status = model.StepCompensated
		case "ticket_rejected", "ticket_expired":
			step := state.Steps[event.StepID]
			if step == nil {
				return nil, fmt.Errorf("event references unknown step %s", event.StepID)
			}
			var data ticketEventData
			_ = json.Unmarshal(event.Data, &data)
			step.Error = data.Reason
		case "run_awaiting_manual":
			if state.Status != model.RunFailed {
				state.Status = model.RunManual
			}
		case "run_completed":
			if state.Status != model.RunFailed {
				state.Status = model.RunCompleted
			}
		case "run_compensated":
			if state.Status != model.RunFailed && !hasManualSteps(state) {
				state.Status = model.RunCompensated
			}
		case "run_failed":
			state.Status = model.RunFailed
			var data runFailedData
			_ = json.Unmarshal(event.Data, &data)
			state.TerminalReason = data.Reason
		}
	}
	return state, nil
}
