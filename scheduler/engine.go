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
	ErrRunExists       = errors.New("run already exists")
	ErrRunNotFound     = errors.New("run not found")
	ErrDefinitionDrift = errors.New("stored definition hash does not match the run")
)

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

func (e *Engine) CreateRun(runID string, def model.Definition) (*model.RunState, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if runID == "" {
		return nil, errors.New("run id is required")
	}
	if events, err := e.journal.Replay(runID); err == nil && len(events) > 0 {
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
	if err := e.journal.SaveDefinition(runID, snapshot); err != nil {
		return nil, err
	}
	if _, err := e.journal.Append(runID, "run_created", "", "", createdData{DefinitionID: def.ID, DefinitionHash: hash}); err != nil {
		return nil, err
	}
	events, _ := e.journal.Replay(runID)
	return project(runID, g, events, hash)
}

func (e *Engine) Run(ctx context.Context, runID string) (*model.RunState, error) {
	return e.execute(ctx, runID, false)
}

func (e *Engine) Resume(ctx context.Context, runID string) (*model.RunState, error) {
	return e.execute(ctx, runID, true)
}

func (e *Engine) execute(ctx context.Context, runID string, resume bool) (*model.RunState, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	owner, err := randomID("worker")
	if err != nil {
		return nil, err
	}
	lease, err := e.leases.Acquire(runID, owner, 2*time.Minute)
	if err != nil {
		return nil, err
	}
	defer e.leases.Release(runID, owner, lease.Generation)
	g, hash, err := e.loadGraph(runID)
	if err != nil {
		return nil, err
	}
	events, replayErr := e.journal.Replay(runID)
	if replayErr != nil && !errors.Is(replayErr, recovery.ErrTruncatedTail) {
		return nil, replayErr
	}
	state, err := project(runID, g, events, hash)
	if err != nil {
		return nil, err
	}
	if state.Status == model.RunCompleted {
		return state, nil
	}
	// Only the explicit run_compensated / run_failed terminal events make a run
	// terminal. A run projected as merely "compensating" died mid-flow and must
	// still be recovered; manual_resolution stays resumable after human repair.
	if state.Status == model.RunFailed {
		return state, nil
	}
	startType := "run_started"
	if resume {
		startType = "run_resumed"
	}
	if _, err := e.journal.Append(runID, startType, "", "", map[string]any{"lease_generation": lease.Generation}); err != nil {
		return nil, err
	}
	state, err = e.State(runID)
	if err != nil {
		return nil, err
	}
	for _, stepID := range g.Topological() {
		if err := ctx.Err(); err != nil {
			return e.State(runID)
		}
		stepState := state.Steps[stepID]
		// Succeeded, compensated and skipped steps are terminal. A failed step
		// whose run has already entered compensation is likewise terminal. A
		// failed or manual step before any compensation gets re-adjudicated:
		// the executor classifies the durable attempt receipt and adopts,
		// re-executes or parks the step again with fresh evidence.
		if stepState.Status == model.StepSucceeded || stepState.Status == model.StepCompensated || stepState.Status == model.StepSkipped {
			continue
		}
		if stepState.Status == model.StepFailed && state.Status != model.RunRunning {
			continue
		}
		spec, _ := g.Step(stepID)
		ready, blocked := dependencies(state, spec)
		if blocked {
			_, _ = e.journal.Append(runID, "step_skipped", stepID, "", map[string]string{"reason": "dependency did not succeed"})
			state, _ = e.State(runID)
			continue
		}
		if !ready {
			continue
		}
		attemptID := stepState.AttemptID
		closedAttempt := ""
		if attemptID == "" {
			attemptID, err = randomID(stepID)
			if err != nil {
				return nil, err
			}
			if _, err := e.journal.Append(runID, "step_started", stepID, attemptID, nil); err != nil {
				return nil, err
			}
		}
		result, execErr := e.executor.Execute(ctx, runID, spec, attemptID)
		if errors.Is(execErr, attempts.ErrInjectedAfterEffect) {
			return e.State(runID)
		}
		if errors.Is(execErr, attempts.ErrAttemptClosed) {
			// The prior attempt failed before any effect. Its identity is
			// terminal, so a fresh attempt is started and the two are linked.
			closedAttempt = attemptID
			attemptID, err = randomID(stepID)
			if err != nil {
				return nil, err
			}
			if _, err := e.journal.Append(runID, "step_started", stepID, attemptID, map[string]string{"replaced_attempt": closedAttempt}); err != nil {
				return nil, err
			}
			result, execErr = e.executor.Execute(ctx, runID, spec, attemptID)
			if errors.Is(execErr, attempts.ErrInjectedAfterEffect) {
				return e.State(runID)
			}
		}
		if isManualEffectError(execErr) {
			// Damaged or conflicting dangling effect: stop this branch in an
			// explainable state while independent branches keep progressing.
			_, _ = e.journal.Append(runID, "step_manual_intervention", stepID, attemptID, map[string]string{"error": execErr.Error()})
			state, _ = e.State(runID)
			continue
		}
		if execErr != nil {
			_, _ = e.journal.Append(runID, "step_failed", stepID, attemptID, map[string]string{"error": execErr.Error()})
			state, _ = e.State(runID)
			if _, err := e.journal.Append(runID, "run_compensating", "", "", map[string]string{"failed_step": stepID}); err != nil {
				return nil, err
			}
			for _, compensateID := range compensation.Plan(g, state, stepID) {
				candidate := state.Steps[compensateID]
				if candidate == nil || candidate.Binding == nil {
					continue
				}
				_, _ = e.journal.Append(runID, "compensation_started", compensateID, candidate.AttemptID, nil)
				receipt, compErr := e.compensator.Apply(*candidate.Binding)
				if errors.Is(compErr, compensation.ErrManualResolution) {
					_, _ = e.journal.Append(runID, "compensation_manual", compensateID, candidate.AttemptID, receipt)
					continue
				}
				if compErr != nil {
					return e.State(runID)
				}
				_, _ = e.journal.Append(runID, "compensation_completed", compensateID, candidate.AttemptID, receipt)
			}
			state, _ = e.State(runID)
			continue
		}
		if result.Reused {
			note := model.RecoveryNote{AttemptID: result.RecordID, Outcome: result.Outcome, Reason: result.Reason, ReplacedAttempt: closedAttempt, RecordedAt: time.Now().UTC().Format(time.RFC3339Nano)}
			if _, err := e.journal.Append(runID, "effect_reconciled", stepID, attemptID, reconcileData{Binding: result.Binding, Recovery: note}); err != nil {
				return nil, err
			}
		} else {
			if _, err := e.journal.Append(runID, "effect_applied", stepID, attemptID, result.Binding); err != nil {
				return nil, err
			}
		}
		if _, err := e.journal.Append(runID, "step_succeeded", stepID, attemptID, nil); err != nil {
			return nil, err
		}
		state, _ = e.State(runID)
	}
	// Decide the run terminal from the projected state instead of local flags,
	// so resuming a run that already reached a terminal state cannot append a
	// contradictory second terminal event.
	switch state.Status {
	case model.RunManual:
		_, err = e.journal.Append(runID, "run_failed", "", "", map[string]string{"reason": "manual resolution required"})
	case model.RunCompensating:
		_, err = e.journal.Append(runID, "run_compensated", "", "", nil)
	case model.RunRunning:
		_, err = e.journal.Append(runID, "run_completed", "", "", nil)
	}
	if err != nil {
		return nil, err
	}
	return e.State(runID)
}

func isManualEffectError(err error) bool {
	return errors.Is(err, attempts.ErrEffectConflict) ||
		errors.Is(err, attempts.ErrReceiptCorrupt) ||
		errors.Is(err, attempts.ErrAttemptConflict)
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
	g, hash, err := e.loadGraph(runID)
	if err != nil {
		return nil, err
	}
	events, err := e.journal.Replay(runID)
	if err != nil {
		return nil, err
	}
	return project(runID, g, events, hash)
}

func (e *Engine) Events(runID string) ([]recovery.Event, error)  { return e.journal.Replay(runID) }
func (e *Engine) Bindings(runID string) ([]model.Binding, error) { return e.artifacts.List(runID) }
func (e *Engine) CompensationReceipts(runID string) ([]model.CompensationReceipt, error) {
	return e.compensator.List(runID)
}

func (e *Engine) loadGraph(runID string) (*workflow.Graph, string, error) {
	b, err := e.journal.LoadDefinition(runID)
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
	events, replayErr := e.journal.Replay(runID)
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
