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
	DefinitionID      string `json:"definition_id"`
	DefinitionVersion int    `json:"definition_version,omitempty"`
	DefinitionHash    string `json:"definition_hash"`
}

// migrationData is the payload of definition_migrated events. Historical events
// are never rewritten; aliases carried by these events translate old step ids
// while projecting onto the current graph.
type migrationData struct {
	DefinitionID      string            `json:"definition_id"`
	DefinitionVersion int               `json:"definition_version"`
	DefinitionHash    string            `json:"definition_hash"`
	FromVersion       int               `json:"from_version"`
	Mapping           map[string]string `json:"mapping"`
}

func project(runID string, g *workflow.Graph, events []recovery.Event, definitionHash string, aliases map[string]string) (*model.RunState, error) {
	now := time.Now().UTC()
	state := &model.RunState{ID: runID, DefinitionID: g.Definition.ID, DefinitionVersion: g.Definition.Version, DefinitionHash: definitionHash, Status: model.RunPending, Steps: map[string]*model.StepState{}, CreatedAt: now, UpdatedAt: now}
	for _, spec := range g.Definition.Steps {
		state.Steps[spec.ID] = &model.StepState{ID: spec.ID, Status: model.StepPending}
	}
	resolve := func(stepID string) string {
		if mapped, ok := aliases[stepID]; ok && mapped != "" {
			return mapped
		}
		return stepID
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
			if data.DefinitionVersion > 0 {
				state.DefinitionVersion = data.DefinitionVersion
			}
		case "definition_migrated":
			var data migrationData
			if err := json.Unmarshal(event.Data, &data); err != nil {
				return nil, err
			}
			state.DefinitionID = data.DefinitionID
			state.DefinitionVersion = data.DefinitionVersion
			state.DefinitionHash = data.DefinitionHash
		case "run_started", "run_resumed":
			state.Status = model.RunRunning
		case "step_started":
			step := state.Steps[resolve(event.StepID)]
			if step == nil {
				return nil, fmt.Errorf("event references unknown step %s", event.StepID)
			}
			step.Status, step.AttemptID, step.Error = model.StepRunning, event.AttemptID, ""
		case "effect_applied", "effect_reconciled":
			step := state.Steps[resolve(event.StepID)]
			if step == nil {
				return nil, fmt.Errorf("event references unknown step %s", event.StepID)
			}
			var binding model.Binding
			if err := json.Unmarshal(event.Data, &binding); err != nil {
				return nil, err
			}
			// The binding keeps the original step id on purpose: artifact
			// ownership and compensation receipts remain bound to the identity
			// that produced the effect.
			step.Binding, step.AttemptID = &binding, event.AttemptID
		case "step_succeeded":
			step := state.Steps[resolve(event.StepID)]
			if step == nil {
				return nil, fmt.Errorf("event references unknown step %s", event.StepID)
			}
			step.Status = model.StepSucceeded
		case "step_failed":
			step := state.Steps[resolve(event.StepID)]
			if step == nil {
				return nil, fmt.Errorf("event references unknown step %s", event.StepID)
			}
			step.Status, state.FailureStep = model.StepFailed, resolve(event.StepID)
			var data struct {
				Error string `json:"error"`
			}
			_ = json.Unmarshal(event.Data, &data)
			step.Error = data.Error
		case "step_skipped":
			step := state.Steps[resolve(event.StepID)]
			if step == nil {
				return nil, fmt.Errorf("event references unknown step %s", event.StepID)
			}
			step.Status = model.StepSkipped
		case "run_compensating":
			state.Status = model.RunCompensating
		case "compensation_started":
			step := state.Steps[resolve(event.StepID)]
			if step == nil {
				return nil, fmt.Errorf("event references unknown step %s", event.StepID)
			}
			step.Status = model.StepCompensating
		case "compensation_completed":
			step := state.Steps[resolve(event.StepID)]
			if step == nil {
				return nil, fmt.Errorf("event references unknown step %s", event.StepID)
			}
			step.Status = model.StepCompensated
		case "compensation_manual":
			step := state.Steps[resolve(event.StepID)]
			if step == nil {
				return nil, fmt.Errorf("event references unknown step %s", event.StepID)
			}
			step.Status, state.Status = model.StepManual, model.RunManual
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
