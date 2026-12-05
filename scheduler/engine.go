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

const defaultLeaseTTL = 2 * time.Minute

type engineOptions struct {
	now           func() time.Time
	leaseTTL      time.Duration
	renewInterval time.Duration
}

// EngineOption tunes lease timing. The defaults are suitable for production;
// the options exist so tests can drive expiry deterministically.
type EngineOption func(*engineOptions)

// WithLeaseTTL overrides the initial lease duration and the duration each
// renewal grants.
func WithLeaseTTL(ttl time.Duration) EngineOption {
	return func(o *engineOptions) { o.leaseTTL = ttl }
}

// WithRenewInterval overrides how often the held lease is renewed while a run
// executes. Pass a duration larger than the TTL to effectively disable renewal.
func WithRenewInterval(d time.Duration) EngineOption {
	return func(o *engineOptions) { o.renewInterval = d }
}

// withClock injects a clock into lease expiry decisions. Test-only.
func withClock(now func() time.Time) EngineOption {
	return func(o *engineOptions) { o.now = now }
}

type Engine struct {
	root          string
	journal       *recovery.Journal
	leases        *recovery.LeaseStore
	artifacts     *artifacts.Store
	executor      *attempts.Executor
	compensator   *compensation.Manager
	now           func() time.Time
	leaseTTL      time.Duration
	renewInterval time.Duration
	mu            sync.Mutex
}

func Open(root string, faults attempts.FaultInjector, opts ...EngineOption) (*Engine, error) {
	if root == "" {
		return nil, errors.New("engine root is required")
	}
	options := engineOptions{now: time.Now, leaseTTL: defaultLeaseTTL, renewInterval: defaultLeaseTTL / 3}
	for _, opt := range opts {
		opt(&options)
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	stateRoot := filepath.Join(root, "state")
	journal, err := recovery.NewJournal(stateRoot)
	if err != nil {
		return nil, err
	}
	leases := recovery.NewLeaseStore(stateRoot).WithClock(options.now)
	// Events validate their fence against the same durable lease records.
	journal.BindLeaseStore(leases)
	artifactStore, err := artifacts.New(filepath.Join(root, "artifacts"))
	if err != nil {
		return nil, err
	}
	executor, err := attempts.NewExecutor(filepath.Join(root, "attempts"), artifactStore, faults, leases)
	if err != nil {
		return nil, err
	}
	manager, err := compensation.New(filepath.Join(root, "compensation"), artifactStore, leases)
	if err != nil {
		return nil, err
	}
	return &Engine{root: root, journal: journal, leases: leases, artifacts: artifactStore, executor: executor, compensator: manager, now: options.now, leaseTTL: options.leaseTTL, renewInterval: options.renewInterval}, nil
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
	// run_created predates any lease and is the only event allowed to carry a
	// zero fence.
	if _, err := e.journal.Append(runID, "run_created", "", "", createdData{DefinitionID: def.ID, DefinitionHash: hash}, recovery.Fence{}); err != nil {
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
	lease, err := e.leases.Acquire(runID, owner, e.leaseTTL)
	if err != nil {
		return nil, err
	}
	defer e.leases.Release(runID, owner, lease.Generation)
	fence := recovery.Fence{Generation: lease.Generation, Owner: owner}
	stopRenew, renewErr := e.startRenewer(runID, owner, lease.Generation)
	defer stopRenew()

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
	// The generation travels inside the event itself (and its hash), not just
	// in an optional payload blob.
	if _, err := e.journal.Append(runID, startType, "", "", nil, fence); err != nil {
		return nil, err
	}
	state, err = e.State(runID)
	if err != nil {
		return nil, err
	}
	var hadFailure, manual bool
	for _, stepID := range g.Topological() {
		// Fence gate on every dispatch: a superseded holder stops here even if
		// its renewer goroutine has not noticed yet.
		if err := e.fenced(runID, fence, renewErr); err != nil {
			return e.State(runID)
		}
		if err := ctx.Err(); err != nil {
			return e.State(runID)
		}
		stepState := state.Steps[stepID]
		if stepState.Status == model.StepSucceeded || stepState.Status == model.StepCompensated || stepState.Status == model.StepManual || stepState.Status == model.StepSkipped {
			continue
		}
		spec, _ := g.Step(stepID)
		ready, blocked := dependencies(state, spec)
		if blocked {
			if _, err := e.journal.Append(runID, "step_skipped", stepID, "", map[string]string{"reason": "dependency did not succeed"}, fence); err != nil {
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
			if _, err := e.journal.Append(runID, "step_started", stepID, attemptID, nil, fence); err != nil {
				return nil, err
			}
		} else if stepState.Status == model.StepRunning {
			// Recovery probe is itself fenced: only the current generation may
			// reconcile another attempt's persisted effect.
			if record, probeErr := e.executor.Probe(runID, attemptID, fence); probeErr == nil && record.Binding != nil {
				if _, err := e.journal.Append(runID, "effect_reconciled", stepID, attemptID, record.Binding, fence); err != nil {
					return nil, err
				}
				if _, err := e.journal.Append(runID, "step_succeeded", stepID, attemptID, nil, fence); err != nil {
					return nil, err
				}
				state, _ = e.State(runID)
				continue
			}
		}
		binding, execErr := e.executor.Execute(ctx, runID, spec, attemptID, fence)
		if errors.Is(execErr, attempts.ErrInjectedAfterEffect) {
			return e.State(runID)
		}
		if isFenceError(execErr) {
			// A newer generation took over mid-attempt. Its resume will probe
			// the persisted receipt and reconcile the effect; do not write more.
			return e.State(runID)
		}
		if execErr != nil {
			hadFailure = true
			if err := e.fenced(runID, fence, renewErr); err != nil {
				return e.State(runID)
			}
			if _, err := e.journal.Append(runID, "step_failed", stepID, attemptID, map[string]string{"error": execErr.Error()}, fence); err != nil {
				return nil, err
			}
			state, _ = e.State(runID)
			if _, err := e.journal.Append(runID, "run_compensating", "", "", map[string]string{"failed_step": stepID}, fence); err != nil {
				return nil, err
			}
			for _, compensateID := range compensation.Plan(g, state, stepID) {
				if err := e.fenced(runID, fence, renewErr); err != nil {
					return e.State(runID)
				}
				candidate := state.Steps[compensateID]
				if candidate == nil || candidate.Binding == nil {
					continue
				}
				if _, err := e.journal.Append(runID, "compensation_started", compensateID, candidate.AttemptID, nil, fence); err != nil {
					return nil, err
				}
				receipt, compErr := e.compensator.Apply(*candidate.Binding, fence)
				if errors.Is(compErr, compensation.ErrManualResolution) {
					manual = true
					if _, err := e.journal.Append(runID, "compensation_manual", compensateID, candidate.AttemptID, receipt, fence); err != nil {
						return nil, err
					}
					continue
				}
				if compErr != nil {
					return e.State(runID)
				}
				if _, err := e.journal.Append(runID, "compensation_completed", compensateID, candidate.AttemptID, receipt, fence); err != nil {
					return nil, err
				}
			}
			state, _ = e.State(runID)
			continue
		}
		if _, err := e.journal.Append(runID, "effect_applied", stepID, attemptID, binding, fence); err != nil {
			return nil, err
		}
		if _, err := e.journal.Append(runID, "step_succeeded", stepID, attemptID, nil, fence); err != nil {
			return nil, err
		}
		state, _ = e.State(runID)
	}
	// Terminal events are journal-appended under the fence as well, so only the
	// valid generation can write the final run status.
	if manual {
		_, err = e.journal.Append(runID, "run_failed", "", "", map[string]string{"reason": "manual compensation required"}, fence)
	} else if hadFailure || state.FailureStep != "" {
		_, err = e.journal.Append(runID, "run_compensated", "", "", nil, fence)
	} else {
		_, err = e.journal.Append(runID, "run_completed", "", "", nil, fence)
	}
	if err != nil {
		return nil, err
	}
	return e.State(runID)
}

// startRenewer keeps the lease alive while the run executes. Renewal is a
// compare-and-swap on the exact generation, so a superseded holder gets
// ErrLeaseFenced from the first failed renewal and the dispatch loop fence gate
// stops the run.
func (e *Engine) startRenewer(runID, owner string, generation uint64) (func(), <-chan error) {
	stop := make(chan struct{})
	done := make(chan struct{})
	errCh := make(chan error, 1)
	go func() {
		defer close(done)
		ticker := time.NewTicker(e.renewInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				if _, err := e.leases.Renew(runID, owner, generation, e.leaseTTL); err != nil {
					select {
					case errCh <- err:
					default:
					}
					return
				}
			}
		}
	}()
	return func() {
		close(stop)
		<-done
	}, errCh
}

// fenced checks both the renewer's outcome and the live lease record.
func (e *Engine) fenced(runID string, fence recovery.Fence, renewErr <-chan error) error {
	select {
	case err := <-renewErr:
		if err != nil {
			return err
		}
		return recovery.ErrLeaseFenced
	default:
	}
	return e.leases.Validate(runID, fence)
}

func isFenceError(err error) bool {
	return errors.Is(err, recovery.ErrLeaseFenced) ||
		errors.Is(err, recovery.ErrLeaseExpired) ||
		errors.Is(err, recovery.ErrLeaseReleased) ||
		errors.Is(err, recovery.ErrEventFenced)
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

func (e *Engine) Events(runID string) ([]recovery.Event, error) { return e.journal.Replay(runID) }

// VerifyFences exposes the journal audit proving every event is attributed to
// a non-zero, monotonic lease generation.
func (e *Engine) VerifyFences(runID string) error {
	return e.journal.VerifyFences(runID)
}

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
