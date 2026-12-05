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

// project builds the run state from the hash-chained event log. Every event
// must belong to both the requested run and the requested tenant boundary; a
// mismatch is a corruption/cross-tenant condition and fails projection rather
// than leaking state across boundaries.
func project(tenant, runID string, g *workflow.Graph, events []recovery.Event, definitionHash string) (*model.RunState, error) {
	tenant = model.NormalizeTenant(tenant)
	now := time.Now().UTC()
	state := &model.RunState{ID: runID, TenantID: tenant, DefinitionID: g.Definition.ID, DefinitionHash: definitionHash, Status: model.RunPending, Steps: map[string]*model.StepState{}, CreatedAt: now, UpdatedAt: now}
	for _, spec := range g.Definition.Steps {
		state.Steps[spec.ID] = &model.StepState{ID: spec.ID, Status: model.StepPending}
	}
	manualPending := map[string]bool{}
	for _, event := range events {
		if event.RunID != runID {
			return nil, fmt.Errorf("event belongs to %s", event.RunID)
		}
		if event.TenantID != "" && !model.SameTenant(event.TenantID, tenant) {
			return nil, fmt.Errorf("%w: event %d belongs to tenant %q", model.ErrCrossTenant, event.Seq, event.TenantID)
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
		case "run_cloned":
			// The clone is a fresh run; its creation event already established
			// identity. The clone marker is retained in the log for lineage.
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
			if binding.RunID != runID || !model.SameTenant(binding.TenantID, tenant) {
				return nil, fmt.Errorf("%w: binding on event %d is outside run %s/%s", model.ErrCrossTenant, event.Seq, tenant, runID)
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
			manualPending[event.StepID] = true
		case "manual_confirmed":
			step := state.Steps[event.StepID]
			if step != nil {
				// Human owner has re-validated the tenant and closed the
				// manual-resolution loop; the step's compensation authority is
				// satisfied (the receipt records what was/was not removed).
				step.Status = model.StepCompensated
				step.Error = ""
			}
			delete(manualPending, event.StepID)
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
	// A manual-resolution run becomes compensated once every step that was
	// parked for manual confirmation has been confirmed by its tenant owner.
	if state.Status == model.RunManual && len(manualPending) == 0 && hasManualHistory(events) {
		state.Status = model.RunCompensated
	}
	return state, nil
}

func hasManualHistory(events []recovery.Event) bool {
	for _, event := range events {
		if event.Type == "compensation_manual" {
			return true
		}
	}
	return false
}
