package scheduler

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"opgraph/artifacts"
	"opgraph/attempts"
	"opgraph/compensation"
	"opgraph/model"
	"opgraph/recovery"
	"opgraph/workflow"
)

var (
	ErrRunExists        = errors.New("run already exists")
	ErrRunNotFound      = errors.New("run not found")
	ErrDefinitionDrift  = errors.New("stored definition hash does not match the run")
	ErrManualNotPending = errors.New("run has no manual resolution awaiting confirmation")
)

// ManualConfirmRequest is the explicit human confirmation of a parked
// manual-resolution step. Every field is tenant-scoped through the engine call.
type ManualConfirmRequest struct {
	StepID    string
	AttemptID string
	Decision  string
	Note      string
}

type Engine struct {
	root        string
	journal     *recovery.Journal
	leases      *recovery.LeaseStore
	artifacts   *artifacts.Store
	executor    *attempts.Executor
	compensator *compensation.Manager
	mu          sync.Mutex
}

func Open(root string, faults attempts.FaultInjector) (*Engine, error) {
	if root == "" {
		return nil, errors.New("engine root is required")
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	journal, err := recovery.NewJournal(filepath.Join(root, "state"))
	if err != nil {
		return nil, err
	}
	artifactStore, err := artifacts.New(filepath.Join(root, "artifacts"))
	if err != nil {
		return nil, err
	}
	executor, err := attempts.NewExecutor(filepath.Join(root, "attempts"), artifactStore, faults)
	if err != nil {
		return nil, err
	}
	manager, err := compensation.New(filepath.Join(root, "compensation"), artifactStore)
	if err != nil {
		return nil, err
	}
	return &Engine{root: root, journal: journal, leases: recovery.NewLeaseStore(filepath.Join(root, "state")), artifacts: artifactStore, executor: executor, compensator: manager}, nil
}

// CreateRun preserves the historical single-tenant entry point; it operates in
// the default tenant and keeps the legacy on-disk layout.
func (e *Engine) CreateRun(runID string, def model.Definition) (*model.RunState, error) {
	return e.CreateRunTenant(model.DefaultTenant, runID, def)
}

// CreateRunTenant creates a run inside the named tenant boundary. Two tenants
// may reuse the same run id without seeing or touching each other's journals,
// definitions, bindings or resources.
func (e *Engine) CreateRunTenant(tenant, runID string, def model.Definition) (*model.RunState, error) {
	tenant = model.NormalizeTenant(tenant)
	if err := model.ValidateTenant(tenant); err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if strings.TrimSpace(runID) == "" {
		return nil, errors.New("run id is required")
	}
	if events, err := e.journal.ReplayTenant(tenant, runID); err == nil && len(events) > 0 {
		return nil, ErrRunExists
	}
	g, err := workflow.Build(def)
	if err != nil {
		return nil, err
	}
	snapshot, hash, err := workflow.Snapshot(def)
	if err != nil {
		return nil, err
	}
	if err := e.journal.SaveDefinitionFor(tenant, runID, snapshot); err != nil {
		return nil, err
	}
	if _, err := e.journal.AppendTenant(tenant, runID, "run_created", "", "", createdData{DefinitionID: def.ID, DefinitionHash: hash}); err != nil {
		return nil, err
	}
	events, _ := e.journal.ReplayTenant(tenant, runID)
	return project(tenant, runID, g, events, hash)
}

func (e *Engine) Run(ctx context.Context, runID string) (*model.RunState, error) {
	return e.RunTenant(ctx, model.DefaultTenant, runID)
}

func (e *Engine) RunTenant(ctx context.Context, tenant, runID string) (*model.RunState, error) {
	return e.execute(ctx, tenant, runID, false)
}

func (e *Engine) Resume(ctx context.Context, runID string) (*model.RunState, error) {
	return e.ResumeTenant(ctx, model.DefaultTenant, runID)
}

// ResumeTenant re-validates the tenant on recovery: the lease, journal, attempt
// receipts and reconciled bindings are all resolved inside the caller's tenant
// scope. A run id that exists only under another tenant is not found.
func (e *Engine) ResumeTenant(ctx context.Context, tenant, runID string) (*model.RunState, error) {
	return e.execute(ctx, tenant, runID, true)
}

func (e *Engine) execute(ctx context.Context, tenant, runID string, resume bool) (*model.RunState, error) {
	tenant = model.NormalizeTenant(tenant)
	if err := model.ValidateTenant(tenant); err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	// Tenant/run existence is checked before any lease or journal mutation so
	// a cross-tenant reference is rejected with no on-disk effect at all.
	g, hash, err := e.loadGraphTenant(tenant, runID)
	if err != nil {
		return nil, err
	}
	owner, err := randomID("worker")
	if err != nil {
		return nil, err
	}
	lease, err := e.leases.AcquireTenant(tenant, runID, owner, 2*time.Minute)
	if err != nil {
		return nil, err
	}
	defer e.leases.ReleaseTenant(tenant, runID, owner, lease.Generation)
	events, replayErr := e.journal.ReplayTenant(tenant, runID)
	if replayErr != nil && !errors.Is(replayErr, recovery.ErrTruncatedTail) {
		return nil, replayErr
	}
	state, err := project(tenant, runID, g, events, hash)
	if err != nil {
		return nil, err
	}
	if state.Status == model.RunCompleted {
		return state, nil
	}
	startType := "run_started"
	if resume {
		startType = "run_resumed"
	}
	if _, err := e.journal.AppendTenant(tenant, runID, startType, "", "", map[string]any{"lease_generation": lease.Generation}); err != nil {
		return nil, err
	}
	state, err = e.StateTenant(tenant, runID)
	if err != nil {
		return nil, err
	}
	var hadFailure, manual bool
	for _, stepID := range g.Topological() {
		if err := ctx.Err(); err != nil {
			return e.StateTenant(tenant, runID)
		}
		stepState := state.Steps[stepID]
		if stepState.Status == model.StepSucceeded || stepState.Status == model.StepCompensated || stepState.Status == model.StepManual || stepState.Status == model.StepSkipped {
			continue
		}
		spec, _ := g.Step(stepID)
		ready, blocked := dependencies(state, spec)
		if blocked {
			_, _ = e.journal.AppendTenant(tenant, runID, "step_skipped", stepID, "", map[string]string{"reason": "dependency did not succeed"})
			state, _ = e.StateTenant(tenant, runID)
			continue
		}
		if !ready {
			continue
		}
		attemptID := stepState.AttemptID
		if attemptID == "" {
			attemptID, err = randomID(stepID)
			if err != nil {
				return nil, err
			}
			if _, err := e.journal.AppendTenant(tenant, runID, "step_started", stepID, attemptID, nil); err != nil {
				return nil, err
			}
		} else if stepState.Status == model.StepRunning {
			if record, probeErr := e.executor.ProbeTenant(tenant, runID, attemptID); probeErr == nil && record.Binding != nil {
				if !model.SameTenant(record.TenantID, tenant) {
					return nil, fmt.Errorf("%w: reconciled attempt %s is outside tenant %q", model.ErrCrossTenant, attemptID, tenant)
				}
				if _, err := e.journal.AppendTenant(tenant, runID, "effect_reconciled", stepID, attemptID, record.Binding); err != nil {
					return nil, err
				}
				if _, err := e.journal.AppendTenant(tenant, runID, "step_succeeded", stepID, attemptID, nil); err != nil {
					return nil, err
				}
				state, _ = e.StateTenant(tenant, runID)
				continue
			}
		}
		binding, execErr := e.executor.ExecuteTenant(tenant, ctx, runID, spec, attemptID)
		if errors.Is(execErr, attempts.ErrInjectedAfterEffect) {
			return e.StateTenant(tenant, runID)
		}
		if execErr != nil {
			hadFailure = true
			_, _ = e.journal.AppendTenant(tenant, runID, "step_failed", stepID, attemptID, map[string]string{"error": execErr.Error()})
			state, _ = e.StateTenant(tenant, runID)
			if _, err := e.journal.AppendTenant(tenant, runID, "run_compensating", "", "", map[string]string{"failed_step": stepID}); err != nil {
				return nil, err
			}
			for _, compensateID := range compensation.Plan(g, state, stepID) {
				candidate := state.Steps[compensateID]
				if candidate == nil || candidate.Binding == nil {
					continue
				}
				// The binding came from this tenant's own projected log; the
				// explicit tenant gate inside ApplyFor is the last boundary
				// check before any compensating filesystem effect.
				if err := artifacts.AssertOwned(*candidate.Binding, tenant); err != nil {
					return nil, err
				}
				_, _ = e.journal.AppendTenant(tenant, runID, "compensation_started", compensateID, candidate.AttemptID, nil)
				receipt, compErr := e.compensator.ApplyFor(tenant, *candidate.Binding)
				if errors.Is(compErr, compensation.ErrManualResolution) {
					manual = true
					_, _ = e.journal.AppendTenant(tenant, runID, "compensation_manual", compensateID, candidate.AttemptID, receipt)
					continue
				}
				if compErr != nil {
					return e.StateTenant(tenant, runID)
				}
				_, _ = e.journal.AppendTenant(tenant, runID, "compensation_completed", compensateID, candidate.AttemptID, receipt)
			}
			state, _ = e.StateTenant(tenant, runID)
			continue
		}
		if _, err := e.journal.AppendTenant(tenant, runID, "effect_applied", stepID, attemptID, binding); err != nil {
			return nil, err
		}
		if _, err := e.journal.AppendTenant(tenant, runID, "step_succeeded", stepID, attemptID, nil); err != nil {
			return nil, err
		}
		state, _ = e.StateTenant(tenant, runID)
	}
	if manual {
		_, err = e.journal.AppendTenant(tenant, runID, "run_failed", "", "", map[string]string{"reason": "manual compensation required"})
	} else if hadFailure || state.FailureStep != "" {
		_, err = e.journal.AppendTenant(tenant, runID, "run_compensated", "", "", nil)
	} else {
		_, err = e.journal.AppendTenant(tenant, runID, "run_completed", "", "", nil)
	}
	if err != nil {
		return nil, err
	}
	return e.StateTenant(tenant, runID)
}

// CloneRun preserves the historical single-tenant surface.
func (e *Engine) CloneRun(sourceRunID, newRunID string) (*model.RunState, error) {
	return e.CloneRunTenant(model.DefaultTenant, sourceRunID, newRunID)
}

// CloneRunTenant creates a new run in the caller's tenant from the immutable
// definition snapshot of the source run in the SAME tenant. The source is
// resolved strictly inside the tenant boundary, so a source run id that
// exists only under another tenant is reported as not found and no clone is
// written. Bindings and compensation receipts are never copied: the clone is a
// fresh execution with its own ownership records and compensation authority.
func (e *Engine) CloneRunTenant(tenant, sourceRunID, newRunID string) (*model.RunState, error) {
	tenant = model.NormalizeTenant(tenant)
	if err := model.ValidateTenant(tenant); err != nil {
		return nil, err
	}
	if strings.TrimSpace(sourceRunID) == "" || strings.TrimSpace(newRunID) == "" {
		return nil, errors.New("source run id and new run id are required")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if events, err := e.journal.ReplayTenant(tenant, newRunID); err == nil && len(events) > 0 {
		return nil, ErrRunExists
	}
	// Tenant re-validation for clone: the source definition is read from the
	// caller's tenant subtree only.
	snapshot, err := e.journal.LoadDefinitionFor(tenant, sourceRunID)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, err
	}
	var def model.Definition
	if err := json.Unmarshal(snapshot, &def); err != nil {
		return nil, err
	}
	g, err := workflow.Build(def)
	if err != nil {
		return nil, err
	}
	_, hash, err := workflow.Snapshot(def)
	if err != nil {
		return nil, err
	}
	if err := e.journal.SaveDefinitionFor(tenant, newRunID, snapshot); err != nil {
		return nil, err
	}
	if _, err := e.journal.AppendTenant(tenant, newRunID, "run_created", "", "", createdData{DefinitionID: def.ID, DefinitionHash: hash}); err != nil {
		return nil, err
	}
	if _, err := e.journal.AppendTenant(tenant, newRunID, "run_cloned", "", "", map[string]string{
		"source_run_id": sourceRunID,
		"tenant_id":     tenant,
	}); err != nil {
		return nil, err
	}
	events, _ := e.journal.ReplayTenant(tenant, newRunID)
	return project(tenant, newRunID, g, events, hash)
}

// ConfirmManual preserves the default-tenant surface.
func (e *Engine) ConfirmManual(runID, stepID, attemptID string) (*model.RunState, error) {
	return e.ConfirmManualTenant(model.DefaultTenant, runID, ManualConfirmRequest{StepID: stepID, AttemptID: attemptID})
}

// ConfirmManualTenant re-validates the tenant before a human confirmation takes
// effect: the run graph and event log are loaded from the caller's tenant
// subtree, the parked compensation_manual record and its receipt are checked
// for tenant/run/attempt ownership, and only then is the manual_confirmed
// event appended and the state transitioned. A foreign run or attempt is
// rejected before any journal append or state change.
func (e *Engine) ConfirmManualTenant(tenant, runID string, req ManualConfirmRequest) (*model.RunState, error) {
	tenant = model.NormalizeTenant(tenant)
	if err := model.ValidateTenant(tenant); err != nil {
		return nil, err
	}
	if strings.TrimSpace(runID) == "" {
		return nil, errors.New("run id is required")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	// Tenant gate first: a foreign or missing run is rejected before a lease
	// is created or the confirmation log is touched.
	g, hash, err := e.loadGraphTenant(tenant, runID)
	if err != nil {
		return nil, err
	}
	owner, err := randomID("manual-confirm")
	if err != nil {
		return nil, err
	}
	lease, err := e.leases.AcquireTenant(tenant, runID, owner, 2*time.Minute)
	if err != nil {
		return nil, err
	}
	defer e.leases.ReleaseTenant(tenant, runID, owner, lease.Generation)

	events, replayErr := e.journal.ReplayTenant(tenant, runID)
	if replayErr != nil && !errors.Is(replayErr, recovery.ErrTruncatedTail) {
		return nil, replayErr
	}
	state, err := project(tenant, runID, g, events, hash)
	if err != nil {
		return nil, err
	}

	manualSteps := make([]string, 0)
	for id, step := range state.Steps {
		if step.Status == model.StepManual {
			manualSteps = append(manualSteps, id)
		}
	}
	stepID := strings.TrimSpace(req.StepID)
	if stepID == "" {
		switch {
		case len(manualSteps) == 0:
			return nil, fmt.Errorf("%w: run %s has no step awaiting manual confirmation", ErrManualNotPending, runID)
		case len(manualSteps) == 1:
			stepID = manualSteps[0]
		default:
			return nil, errors.New("step_id is required when multiple steps await manual confirmation")
		}
	}
	step := state.Steps[stepID]
	if step == nil {
		return nil, fmt.Errorf("unknown step %q", stepID)
	}
	if step.Status != model.StepManual {
		return nil, fmt.Errorf("%w: step %s is %s", ErrManualNotPending, stepID, step.Status)
	}

	// Find the authoritative compensation_manual event in this tenant's log.
	var manualReceipt *model.CompensationReceipt
	manualEventAttempt := ""
	for i := len(events) - 1; i >= 0; i-- {
		ev := events[i]
		if ev.Type == "compensation_manual" && ev.StepID == stepID {
			var receipt model.CompensationReceipt
			if len(ev.Data) > 0 {
				_ = json.Unmarshal(ev.Data, &receipt)
			}
			manualReceipt = &receipt
			manualEventAttempt = ev.AttemptID
			break
		}
	}

	attemptID := strings.TrimSpace(req.AttemptID)
	if attemptID == "" {
		attemptID = step.AttemptID
	}
	if attemptID == "" {
		attemptID = manualEventAttempt
	}
	if manualReceipt != nil && manualReceipt.RunID != "" {
		if manualReceipt.RunID != runID || !model.SameTenant(manualReceipt.TenantID, tenant) {
			return nil, fmt.Errorf("%w: manual receipt is outside tenant %q run %q", model.ErrCrossTenant, tenant, runID)
		}
		if attemptID == "" {
			attemptID = manualReceipt.AttemptID
		}
		if strings.TrimSpace(req.AttemptID) != "" && manualReceipt.AttemptID != "" && req.AttemptID != manualReceipt.AttemptID {
			return nil, fmt.Errorf("%w: attempt %q does not match the manual resolution attempt %q", model.ErrCrossTenant, req.AttemptID, manualReceipt.AttemptID)
		}
	}
	// Cross-check the durable receipt store inside the tenant boundary when the
	// attempt is identifiable. A missing receipt is tolerated because the
	// journal event itself carries the receipt; a wrong-tenant receipt is not.
	if attemptID != "" {
		if receipt, getErr := e.compensator.GetFor(tenant, runID, attemptID); getErr == nil {
			if receipt.StepID != stepID {
				return nil, fmt.Errorf("attempt %s is bound to step %s, not %s", attemptID, receipt.StepID, stepID)
			}
			if !model.SameTenant(receipt.TenantID, tenant) {
				return nil, fmt.Errorf("%w: compensation receipt %s/%s", model.ErrCrossTenant, runID, attemptID)
			}
		} else if errors.Is(getErr, model.ErrCrossTenant) {
			return nil, getErr
		} else if !errors.Is(getErr, os.ErrNotExist) {
			return nil, getErr
		}
	}

	decision := strings.TrimSpace(req.Decision)
	if decision == "" {
		decision = "confirmed"
	}
	switch decision {
	case "confirmed", "acknowledged", "accepted", "manual_confirmed":
	default:
		return nil, fmt.Errorf("unsupported manual decision %q (want confirmed)", decision)
	}
	note := strings.TrimSpace(req.Note)
	data := map[string]any{
		"tenant_id":  tenant,
		"step_id":    stepID,
		"attempt_id": attemptID,
		"decision":   decision,
		"note":       note,
	}
	if manualReceipt != nil {
		data["receipt_outcome"] = manualReceipt.Outcome
		data["explanation"] = manualReceipt.Explanation
	}
	if _, err := e.journal.AppendTenant(tenant, runID, "manual_confirmed", stepID, attemptID, data); err != nil {
		return nil, err
	}
	return e.StateTenant(tenant, runID)
}

func dependencies(state *model.RunState, spec model.StepSpec) (ready, blocked bool) {
	for _, dep := range spec.DependsOn {
		status := state.Steps[dep].Status
		switch status {
		case model.StepSucceeded:
			continue
		case model.StepFailed, model.StepCompensated, model.StepManual, model.StepSkipped:
			return false, true
		default:
			return false, false
		}
	}
	return true, false
}

func (e *Engine) State(runID string) (*model.RunState, error) {
	return e.StateTenant(model.DefaultTenant, runID)
}

func (e *Engine) StateTenant(tenant, runID string) (*model.RunState, error) {
	g, hash, err := e.loadGraphTenant(tenant, runID)
	if err != nil {
		return nil, err
	}
	events, err := e.journal.ReplayTenant(tenant, runID)
	if err != nil {
		return nil, err
	}
	return project(tenant, runID, g, events, hash)
}

func (e *Engine) Events(runID string) ([]recovery.Event, error) {
	return e.EventsTenant(model.DefaultTenant, runID)
}

func (e *Engine) EventsTenant(tenant, runID string) ([]recovery.Event, error) {
	if _, _, err := e.loadGraphTenant(tenant, runID); err != nil {
		return nil, err
	}
	return e.journal.ReplayTenant(tenant, runID)
}

func (e *Engine) Bindings(runID string) ([]model.Binding, error) {
	return e.BindingsTenant(model.DefaultTenant, runID)
}

func (e *Engine) BindingsTenant(tenant, runID string) ([]model.Binding, error) {
	if _, _, err := e.loadGraphTenant(tenant, runID); err != nil {
		return nil, err
	}
	return e.artifacts.ListTenant(tenant, runID)
}

func (e *Engine) BindingTenant(tenant, runID, attemptID string) (model.Binding, error) {
	if _, _, err := e.loadGraphTenant(tenant, runID); err != nil {
		return model.Binding{}, err
	}
	return e.artifacts.GetFor(tenant, runID, attemptID)
}

func (e *Engine) CompensationReceipts(runID string) ([]model.CompensationReceipt, error) {
	return e.CompensationReceiptsTenant(model.DefaultTenant, runID)
}

func (e *Engine) CompensationReceiptsTenant(tenant, runID string) ([]model.CompensationReceipt, error) {
	if _, _, err := e.loadGraphTenant(tenant, runID); err != nil {
		return nil, err
	}
	return e.compensator.ListTenant(tenant, runID)
}

func (e *Engine) CompensationReceiptTenant(tenant, runID, attemptID string) (model.CompensationReceipt, error) {
	if _, _, err := e.loadGraphTenant(tenant, runID); err != nil {
		return model.CompensationReceipt{}, err
	}
	return e.compensator.GetFor(tenant, runID, attemptID)
}

func (e *Engine) loadGraph(runID string) (*workflow.Graph, string, error) {
	return e.loadGraphTenant(model.DefaultTenant, runID)
}

func (e *Engine) loadGraphTenant(tenant, runID string) (*workflow.Graph, string, error) {
	b, err := e.journal.LoadDefinitionFor(tenant, runID)
	if errors.Is(err, os.ErrNotExist) {
		return nil, "", ErrRunNotFound
	}
	if err != nil {
		return nil, "", err
	}
	var def model.Definition
	if err := json.Unmarshal(b, &def); err != nil {
		return nil, "", err
	}
	g, err := workflow.Build(def)
	if err != nil {
		return nil, "", err
	}
	_, hash, err := workflow.Snapshot(def)
	if err != nil {
		return nil, "", err
	}
	events, replayErr := e.journal.ReplayTenant(tenant, runID)
	if replayErr != nil && !errors.Is(replayErr, recovery.ErrTruncatedTail) {
		return nil, "", replayErr
	}
	if len(events) > 0 {
		var data createdData
		if err := json.Unmarshal(events[0].Data, &data); err == nil && data.DefinitionHash != "" && data.DefinitionHash != hash {
			return nil, "", ErrDefinitionDrift
		}
	}
	return g, hash, nil
}

func randomID(prefix string) (string, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s-%d-%s", prefix, time.Now().UTC().UnixMilli(), hex.EncodeToString(b)), nil
}
