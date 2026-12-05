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
	var hadFailure, manual bool
	for _, stepID := range g.Topological() {
		if err := ctx.Err(); err != nil {
			return e.State(runID)
		}
		stepState := state.Steps[stepID]
		if stepState.Status == model.StepSucceeded || stepState.Status == model.StepCompensated || stepState.Status == model.StepManual || stepState.Status == model.StepSkipped {
			continue
		}
		// A recorded failure anchor is revisited on resume. Reconcile its
		// failed-chain closure idempotently instead of treating the anchor as
		// blocked by its own compensated ancestors and rewriting it to
		// "skipped". The anchor remains classified as failed in the receipt.
		if stepState.Status == model.StepFailed {
			var recoveredManual bool
			state, recoveredManual, err = e.reconcileCompensation(runID, g, state, stepID)
			if err != nil {
				return state, err
			}
			if recoveredManual {
				manual = true
			}
			continue
		}
		// A compensation that started but was not acknowledged (process stop
		// between the effect and its journal completion) is finished here.
		// reconcileCompensation never redeems a receipt that already exists.
		if stepState.Status == model.StepCompensating {
			anchor := state.FailureStep
			if anchor == "" {
				anchor = stepID
			}
			var recoveredManual bool
			state, recoveredManual, err = e.reconcileCompensation(runID, g, state, anchor)
			if err != nil {
				return state, err
			}
			if recoveredManual {
				manual = true
			}
			continue
		}
		spec, _ := g.Step(stepID)
		ready, blocked := dependencies(state, spec)
		if blocked {
			if _, err := e.journal.Append(runID, "step_skipped", stepID, "", map[string]string{"reason": "dependency did not succeed"}); err != nil {
				return nil, err
			}
			state, _ = e.State(runID)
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
			if _, err := e.journal.Append(runID, "step_started", stepID, attemptID, nil); err != nil {
				return nil, err
			}
		} else if stepState.Status == model.StepRunning {
			if record, probeErr := e.executor.Probe(runID, attemptID); probeErr == nil && record.Binding != nil {
				if _, err := e.journal.Append(runID, "effect_reconciled", stepID, attemptID, record.Binding); err != nil {
					return nil, err
				}
				if _, err := e.journal.Append(runID, "step_succeeded", stepID, attemptID, nil); err != nil {
					return nil, err
				}
				state, _ = e.State(runID)
				continue
			}
		}
		binding, execErr := e.executor.Execute(ctx, runID, spec, attemptID)
		if errors.Is(execErr, attempts.ErrInjectedAfterEffect) {
			return e.State(runID)
		}
		if execErr != nil {
			hadFailure = true
			if _, err := e.journal.Append(runID, "step_failed", stepID, attemptID, map[string]string{"error": execErr.Error()}); err != nil {
				return nil, err
			}
			state, _ = e.State(runID)
			if _, err := e.journal.Append(runID, "run_compensating", "", "", map[string]string{"failed_step": stepID}); err != nil {
				return nil, err
			}
			var compensationManual bool
			state, compensationManual, err = e.reconcileCompensation(runID, g, state, stepID)
			if err != nil {
				return state, err
			}
			if compensationManual {
				manual = true
			}
			continue
		}
		if _, err := e.journal.Append(runID, "effect_applied", stepID, attemptID, binding); err != nil {
			return nil, err
		}
		if _, err := e.journal.Append(runID, "step_succeeded", stepID, attemptID, nil); err != nil {
			return nil, err
		}
		state, _ = e.State(runID)
	}
	switch {
	case manual:
		_, err = e.journal.Append(runID, "run_failed", "", "", map[string]string{"reason": "manual compensation required"})
	case state.Status == model.RunManual:
		// Manual resolution was already recorded by an earlier recovery;
		// repeated resume must not append another settlement marker.
	case state.Status == model.RunCompensated:
		// The run already carries its run_compensated settlement marker and
		// all compensations are settled; this recovery pass only verified it.
	case hadFailure || state.Status == model.RunCompensating:
		// A new failure was handled this pass, or a compensation chain was
		// interrupted (status still compensating) and just finished.
		_, err = e.journal.Append(runID, "run_compensated", "", "", nil)
	default:
		_, err = e.journal.Append(runID, "run_completed", "", "", nil)
	}
	if err != nil {
		return nil, err
	}
	return e.State(runID)
}

// reconcileCompensation applies the reverse-dependency compensation plan for
// failedStep. It is the single compensation entry point used by the initial
// failure handling and by every later recovery pass. It is idempotent:
//   - nodes already projected as compensated or manual are skipped;
//   - a durable compensation receipt means the redemption already happened,
//     so only the missing journal acknowledgement is re-appended;
//   - Manager.Apply additionally deduplicates by (run, attempt) identity.
//
// Returns the refreshed state and whether any node requires manual resolution.
func (e *Engine) reconcileCompensation(runID string, g *workflow.Graph, state *model.RunState, failedStep string) (*model.RunState, bool, error) {
	if failedStep == "" {
		return state, false, nil
	}
	plan := compensation.Plan(g, state, failedStep)
	manual := false
	for _, compensateID := range plan {
		candidate := state.Steps[compensateID]
		if candidate == nil || candidate.Binding == nil {
			continue
		}
		if candidate.Status == model.StepCompensated || candidate.Status == model.StepManual {
			continue
		}
		// Durable receipt fence: the compensation was already redeemed (the
		// receipt is written atomically before the journal completion event).
		if receipt, getErr := e.compensator.Get(runID, candidate.AttemptID); getErr == nil {
			if receipt.Outcome == "manual_resolution" {
				manual = true
				if candidate.Status != model.StepManual {
					if _, err := e.journal.Append(runID, "compensation_manual", compensateID, candidate.AttemptID, receipt); err != nil {
						return state, manual, err
					}
				}
			} else if candidate.Status != model.StepCompensated {
				if _, err := e.journal.Append(runID, "compensation_completed", compensateID, candidate.AttemptID, receipt); err != nil {
					return state, manual, err
				}
			}
			var refreshErr error
			state, refreshErr = e.State(runID)
			if refreshErr != nil {
				return state, manual, refreshErr
			}
			continue
		}
		if candidate.Status != model.StepCompensating {
			if _, err := e.journal.Append(runID, "compensation_started", compensateID, candidate.AttemptID, nil); err != nil {
				return state, manual, err
			}
		}
		receipt, compErr := e.compensator.Apply(*candidate.Binding)
		if errors.Is(compErr, compensation.ErrManualResolution) {
			manual = true
			if _, err := e.journal.Append(runID, "compensation_manual", compensateID, candidate.AttemptID, receipt); err != nil {
				return state, manual, err
			}
			var refreshErr error
			state, refreshErr = e.State(runID)
			if refreshErr != nil {
				return state, manual, refreshErr
			}
			continue
		}
		if compErr != nil {
			return state, manual, compErr
		}
		if _, err := e.journal.Append(runID, "compensation_completed", compensateID, candidate.AttemptID, receipt); err != nil {
			return state, manual, err
		}
		var refreshErr error
		state, refreshErr = e.State(runID)
		if refreshErr != nil {
			return state, manual, refreshErr
		}
	}
	return state, manual, nil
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
	state, err := project(runID, g, events, hash)
	if err != nil {
		return nil, err
	}
	receipts, err := e.compensator.List(runID)
	if err != nil {
		return nil, err
	}
	state.Receipt = BuildReceipt(runID, g, state, events, receipts)
	return state, nil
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
