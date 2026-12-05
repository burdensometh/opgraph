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
	"sort"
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
	ErrRunExists         = errors.New("run already exists")
	ErrRunNotFound       = errors.New("run not found")
	ErrDefinitionDrift   = errors.New("stored definition hash does not match the run")
	ErrExportUnavailable = errors.New("subgraph export is not available")
	// errRunInterrupted signals that a pass stopped in the crash window between a
	// durable effect and its acknowledgement. It is not surfaced to callers; the
	// run stays "running" and a later resume reconciles it.
	errRunInterrupted = errors.New("run interrupted before acknowledgement")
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
	return e.createRunLocked(runID, def)
}

// createRunLocked persists a run definition and its creation event. It assumes
// the engine lock is already held, which lets a parent orchestration pass create
// child runs without re-entering the non-reentrant mutex.
func (e *Engine) createRunLocked(runID string, def model.Definition) (*model.RunState, error) {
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

type executeOptions struct {
	resume          bool
	leaseGeneration uint64
	// failMode carries the parent-declared subgraph policy when orchestrating a
	// child run. With escalate, the child stops at the first failure and keeps
	// its bindings for the parent to clean; otherwise the child compensates itself.
	failMode string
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
	return e.executeLocked(ctx, runID, executeOptions{resume: resume, leaseGeneration: lease.Generation})
}

// executeLocked runs one orchestration pass. It is safe to call for a child run
// while the parent pass is on the same goroutine because all internal stores are
// independently locked or keyed by run identity.
func (e *Engine) executeLocked(ctx context.Context, runID string, opts executeOptions) (*model.RunState, error) {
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
	// A terminal run is never re-orchestrated: resuming a parent must take over
	// its existing child runs rather than spawn replacements.
	switch state.Status {
	case model.RunCompleted, model.RunCompensated, model.RunManual, model.RunFailed:
		return state, nil
	}
	startType := "run_started"
	if opts.resume {
		startType = "run_resumed"
	}
	if _, err := e.journal.Append(runID, startType, "", "", map[string]any{"lease_generation": opts.leaseGeneration}); err != nil {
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
		spec, _ := g.Step(stepID)
		// A compensation interrupted by a crash is resumed idempotently without
		// re-executing the step's effect.
		if stepState.Status == model.StepCompensating {
			if spec.Operation.Kind == "subgraph" {
				manual = e.compensateSubgraphLocked(runID, spec, stepState) || manual
			} else {
				manual = e.compensateStepLocked(runID, stepID, stepState.AttemptID, *stepState.Binding) || manual
			}
			state, _ = e.State(runID)
			continue
		}
		ready, blocked := dependencies(state, spec)
		if blocked {
			_, _ = e.journal.Append(runID, "step_skipped", stepID, "", map[string]string{"reason": "dependency did not succeed"})
			state, _ = e.State(runID)
			continue
		}
		if !ready {
			continue
		}
		if spec.Operation.Kind == "subgraph" {
			manual, hadFailure, err = e.runSubgraphStepLocked(ctx, runID, spec, stepState, manual, &hadFailure)
			if errors.Is(err, errRunInterrupted) {
				return e.State(runID)
			}
			if err != nil {
				return nil, err
			}
			state, _ = e.State(runID)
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
		if stepState.ResolvedInputs == nil {
			resolved, resolveErr := e.resolveInputsLocked(runID, spec, state)
			if resolveErr != nil {
				return nil, resolveErr
			}
			if resolved != nil {
				if _, err := e.journal.Append(runID, "inputs_resolved", stepID, attemptID, resolved); err != nil {
					return nil, err
				}
			}
		}
		binding, execErr := e.executor.Execute(ctx, runID, spec, attemptID)
		if errors.Is(execErr, attempts.ErrInjectedAfterEffect) {
			return e.State(runID)
		}
		if execErr != nil {
			hadFailure = true
			_, _ = e.journal.Append(runID, "step_failed", stepID, attemptID, map[string]string{"error": execErr.Error()})
			state, _ = e.State(runID)
			if opts.failMode == model.SubgraphPolicyEscalate {
				// Escalated child: stop immediately and leave every binding intact
				// so the parent owns the exactly-once cleanup.
				_, _ = e.journal.Append(runID, "run_failed", "", "", map[string]string{"reason": "failure escalated to parent", "failed_step": stepID})
				return e.State(runID)
			}
			manual = e.handleFailureLocked(runID, g, stepID) || manual
			state, _ = e.State(runID)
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
	if manual {
		_, err = e.journal.Append(runID, "run_failed", "", "", map[string]string{"reason": "manual compensation required"})
	} else if hadFailure || state.FailureStep != "" {
		_, err = e.journal.Append(runID, "run_compensated", "", "", nil)
	} else {
		_, err = e.journal.Append(runID, "run_completed", "", "", nil)
	}
	if err != nil {
		return nil, err
	}
	return e.State(runID)
}

// runSubgraphStepLocked drives one subgraph step. The child run id is derived
// deterministically so a resumed parent re-enters the same child run instead of
// creating a second one.
func (e *Engine) runSubgraphStepLocked(ctx context.Context, parentRunID string, spec model.StepSpec, stepState *model.StepState, manual bool, hadFailure *bool) (bool, bool, error) {
	childRunID := e.childRunID(parentRunID, spec.ID)
	attemptID := stepState.AttemptID
	if attemptID == "" {
		var err error
		attemptID, err = randomID(spec.ID)
		if err != nil {
			return manual, *hadFailure, err
		}
		if _, err := e.journal.Append(parentRunID, "step_started", spec.ID, attemptID, nil); err != nil {
			return manual, *hadFailure, err
		}
		if _, err := e.journal.Append(parentRunID, "subgraph_started", spec.ID, attemptID, subgraphStartedData{ChildRunID: childRunID}); err != nil {
			return manual, *hadFailure, err
		}
	}
	policy := spec.Subgraph.FailurePolicy
	if policy == "" {
		policy = model.SubgraphPolicyInternal
	}
	// Existing child events mean the child run already exists: take it over,
	// never create a replacement. The declared policy is passed down so the
	// child knows whether it may compensate itself.
	existing, err := e.journal.Replay(childRunID)
	if err != nil && !errors.Is(err, recovery.ErrTruncatedTail) {
		return manual, *hadFailure, err
	}
	childOpts := executeOptions{failMode: policy}
	if len(existing) == 0 {
		if _, err := e.createRunLocked(childRunID, spec.Subgraph.Definition); err != nil {
			return manual, *hadFailure, err
		}
	} else {
		childOpts.resume = true
	}
	if _, err := e.executeLocked(ctx, childRunID, childOpts); err != nil {
		return manual, *hadFailure, err
	}
	childState, err := e.State(childRunID)
	if err != nil {
		return manual, *hadFailure, err
	}
	// An in-flight child stopped in the effect/acknowledgement window: the parent
	// must stop too so a later resume reconciles the same attempt identity.
	if childState.Status == model.RunRunning {
		return manual, *hadFailure, errRunInterrupted
	}
	// Re-read the parent step: the snapshot handed in predates driving the child.
	fresh, err := e.State(parentRunID)
	if err != nil {
		return manual, *hadFailure, err
	}
	current := fresh.Steps[spec.ID]
	// Only reduce once: a resumed parent whose reduction event survived must not
	// append a duplicate or flip the recorded outcome.
	if current.Status != model.StepRunning {
		if childState.Status != model.RunCompleted && current.Status == model.StepFailed {
			g, _, loadErr := e.loadGraph(parentRunID)
			if loadErr != nil {
				return manual, *hadFailure, loadErr
			}
			// Re-entered between reduction and compensation: finish the declared
			// cleanup without creating another child run.
			manual = e.handleFailureLocked(parentRunID, g, spec.ID) || manual
		}
		return manual, *hadFailure, nil
	}
	switch childState.Status {
	case model.RunCompleted:
		exports, exportErr := e.reduceExportsLocked(spec, childRunID, childState)
		if exportErr != nil {
			return manual, *hadFailure, exportErr
		}
		if _, err := e.journal.Append(parentRunID, "subgraph_reduced", spec.ID, attemptID, subgraphReducedData{ChildRunID: childRunID, ChildStatus: childState.Status, Exports: exports}); err != nil {
			return manual, *hadFailure, err
		}
		if _, err := e.journal.Append(parentRunID, "step_succeeded", spec.ID, attemptID, nil); err != nil {
			return manual, *hadFailure, err
		}
	default:
		*hadFailure = true
		data := subgraphReducedData{ChildRunID: childRunID, ChildStatus: childState.Status, Error: childFailureReason(childState)}
		if _, err := e.journal.Append(parentRunID, "subgraph_reduced", spec.ID, attemptID, data); err != nil {
			return manual, *hadFailure, err
		}
		if _, err := e.journal.Append(parentRunID, "step_failed", spec.ID, attemptID, map[string]string{"error": data.Error}); err != nil {
			return manual, *hadFailure, err
		}
		g, _, loadErr := e.loadGraph(parentRunID)
		if loadErr != nil {
			return manual, *hadFailure, loadErr
		}
		manual = e.handleFailureLocked(parentRunID, g, spec.ID) || manual
	}
	return manual, *hadFailure, nil
}

// handleFailureLocked runs the reverse compensation closure of failedStep. The
// declared subgraph policy decides where each cleanup happens, and the
// compensation manager is idempotent so a resource is never cleaned twice.
func (e *Engine) handleFailureLocked(runID string, g *workflow.Graph, failedStep string) bool {
	if _, err := e.journal.Append(runID, "run_compensating", "", "", map[string]string{"failed_step": failedStep}); err != nil {
		return false
	}
	eligible := g.Ancestors(failedStep)
	eligible[failedStep] = true
	return e.compensateTreeLocked(runID, g, eligible)
}

// compensateTreeLocked compensates the given eligible step set in reverse
// topological order, descending into subgraph steps according to their policy.
func (e *Engine) compensateTreeLocked(runID string, g *workflow.Graph, eligible map[string]bool) bool {
	state, err := e.State(runID)
	if err != nil {
		return false
	}
	manual := false
	for _, id := range g.ReverseTopological() {
		if !eligible[id] {
			continue
		}
		step := state.Steps[id]
		if step == nil {
			continue
		}
		spec, ok := g.Step(id)
		if !ok {
			continue
		}
		if spec.Operation.Kind == "subgraph" {
			if step.ChildRunID == "" || step.Status == model.StepCompensated || step.Status == model.StepManual {
				continue
			}
			manual = e.compensateSubgraphLocked(runID, spec, step) || manual
			state, _ = e.State(runID)
			continue
		}
		if step.Binding == nil || (step.Status != model.StepSucceeded && step.Status != model.StepFailed && step.Status != model.StepCompensating) {
			continue
		}
		manual = e.compensateStepLocked(runID, id, step.AttemptID, *step.Binding) || manual
		state, _ = e.State(runID)
	}
	return manual
}

// compensateStepLocked compensates one ordinary step. The manager returns the
// stored receipt when the attempt was already compensated, so retries never
// delete or truncate a resource a second time.
func (e *Engine) compensateStepLocked(runID, stepID, attemptID string, binding model.Binding) bool {
	state, _ := e.State(runID)
	// A resumed pass whose start event survived skips the duplicate marker.
	if current := state.Steps[stepID]; current == nil || current.Status != model.StepCompensating {
		_, _ = e.journal.Append(runID, "compensation_started", stepID, attemptID, nil)
	}
	receipt, compErr := e.compensator.Apply(binding)
	if errors.Is(compErr, compensation.ErrManualResolution) {
		_, _ = e.journal.Append(runID, "compensation_manual", stepID, attemptID, receipt)
		return true
	}
	if compErr != nil {
		return false
	}
	_, _ = e.journal.Append(runID, "compensation_completed", stepID, attemptID, receipt)
	return false
}

// compensateSubgraphLocked honours the declared failure policy exactly once:
// internal policy drives the child run's own compensation; escalate policy
// forbids child self-cleanup and the parent physically compensates child
// bindings itself.
func (e *Engine) compensateSubgraphLocked(parentRunID string, spec model.StepSpec, step *model.StepState) bool {
	childRunID := step.ChildRunID
	policy := spec.Subgraph.FailurePolicy
	if policy == "" {
		policy = model.SubgraphPolicyInternal
	}
	// Only open the parent-side compensation phase once: a resumed pass whose
	// start event survived must not append a duplicate marker.
	if step.Status != model.StepCompensating {
		_, _ = e.journal.Append(parentRunID, "subgraph_compensation_started", spec.ID, step.AttemptID, subgraphCompensationData{ChildRunID: childRunID})
	}
	manual := false
	if policy == model.SubgraphPolicyInternal {
		childState, err := e.State(childRunID)
		if err != nil {
			return false
		}
		switch childState.Status {
		case model.RunFailed:
			// The child failed without self-compensating (e.g. an interrupted pass
			// resumed through the parent): drive the child's own compensation and
			// leave the parent's hands off the child's bindings.
			childG, _, loadErr := e.loadGraph(childRunID)
			if loadErr != nil {
				return false
			}
			all := map[string]bool{}
			for _, childStep := range childG.Definition.Steps {
				all[childStep.ID] = true
			}
			_, _ = e.journal.Append(childRunID, "run_compensating", "", "", map[string]string{"requested_by": parentRunID})
			manual = e.compensateTreeLocked(childRunID, childG, all)
			terminal := "run_compensated"
			if manual {
				terminal = "run_failed"
			}
			_, _ = e.journal.Append(childRunID, terminal, "", "", map[string]string{"requested_by": parentRunID})
		case model.RunManual:
			manual = true
		default:
			// RunCompensated: the child already owned and finished its own cleanup;
			// the parent records the observation without touching child resources.
			manual = false
		}
	} else {
		// Escalate: the child run was deliberately left uncompensated. The parent
		// now owns every surviving child binding and applies compensation exactly
		// once, recording receipts under the child run identity.
		// A previous parent pass may already have driven the escalated child
		// through compensation. Detect that from its event chain so we neither
		// re-append lifecycle events nor double-clean; the receipt store still
		// guards every individual binding independently.
		childEvents, replayErr := e.journal.Replay(childRunID)
		if replayErr != nil && !errors.Is(replayErr, recovery.ErrTruncatedTail) {
			return false
		}
		compensationBegan, compensationClosed := false, false
		for _, ev := range childEvents {
			if ev.Type == "run_compensating" {
				compensationBegan = true
			}
			// Only a terminal event emitted after compensation began closes the
			// phase; the earlier run_failed that recorded the step failure does not.
			if compensationBegan && (ev.Type == "run_compensated" || ev.Type == "run_failed") {
				compensationClosed = true
			}
		}
		if !compensationBegan {
			_, _ = e.journal.Append(childRunID, "run_compensating", "", "", map[string]string{"escalated_by": parentRunID})
		}
		for _, item := range e.expandChildBindingsLocked(childRunID) {
			if _, err := e.compensator.Get(item.binding.RunID, item.binding.AttemptID); err == nil {
				continue // already compensated by an earlier parent pass
			}
			_, _ = e.journal.Append(childRunID, "compensation_started", item.stepID, item.binding.AttemptID, nil)
			receipt, compErr := e.compensator.Apply(item.binding)
			if errors.Is(compErr, compensation.ErrManualResolution) {
				manual = true
				_, _ = e.journal.Append(childRunID, "compensation_manual", item.stepID, item.binding.AttemptID, receipt)
				continue
			}
			if compErr != nil {
				continue
			}
			_, _ = e.journal.Append(childRunID, "compensation_completed", item.stepID, item.binding.AttemptID, receipt)
		}
		if !compensationClosed {
			terminal := "run_compensated"
			if manual {
				terminal = "run_failed"
			}
			_, _ = e.journal.Append(childRunID, terminal, "", "", map[string]string{"escalated_by": parentRunID})
		}
	}
	eventType := "subgraph_compensation_completed"
	if manual {
		eventType = "subgraph_compensation_manual"
	}
	_, _ = e.journal.Append(parentRunID, eventType, spec.ID, step.AttemptID, subgraphCompensationData{ChildRunID: childRunID, Outcome: policy})
	return manual
}

type childBinding struct {
	stepID  string
	binding model.Binding
}

// expandChildBindingsLocked returns the child run's surviving bindings in the
// child's reverse topological order, mirroring compensation.Plan semantics.
func (e *Engine) expandChildBindingsLocked(childRunID string) []childBinding {
	childG, _, err := e.loadGraph(childRunID)
	if err != nil {
		return nil
	}
	childState, err := e.State(childRunID)
	if err != nil {
		return nil
	}
	bindings, err := e.artifacts.List(childRunID)
	if err != nil {
		return nil
	}
	byAttempt := map[string]model.Binding{}
	for _, binding := range bindings {
		byAttempt[binding.AttemptID] = binding
	}
	result := make([]childBinding, 0)
	for _, stepID := range childG.ReverseTopological() {
		step := childState.Steps[stepID]
		if step == nil || step.Binding == nil {
			continue
		}
		if step.Status != model.StepSucceeded && step.Status != model.StepFailed {
			continue
		}
		binding, ok := byAttempt[step.Binding.AttemptID]
		if !ok {
			binding = *step.Binding
		}
		result = append(result, childBinding{stepID: stepID, binding: binding})
	}
	return result
}

// reduceExportsLocked projects declared child bindings into artifact references
// the parent graph can consume without taking ownership of the resources.
func (e *Engine) reduceExportsLocked(spec model.StepSpec, childRunID string, childState *model.RunState) ([]model.ArtifactReference, error) {
	refs := make([]model.ArtifactReference, 0, len(spec.Subgraph.Exports))
	for _, export := range spec.Subgraph.Exports {
		step := childState.Steps[export.FromStep]
		if step == nil || step.Status != model.StepSucceeded || step.Binding == nil {
			return nil, fmt.Errorf("%w: %s -> child step %s", ErrExportUnavailable, export.Name, export.FromStep)
		}
		refs = append(refs, model.ArtifactReference{
			Name:       export.Name,
			ChildRunID: childRunID,
			StepID:     export.FromStep,
			AttemptID:  step.Binding.AttemptID,
			Path:       step.Binding.Path,
			Digest:     step.Binding.Digest,
		})
	}
	return refs, nil
}

// resolveInputsLocked turns "ref:<step>.<export>" inputs into durable artifact
// locators and verifies the referenced child binding still exists.
func (e *Engine) resolveInputsLocked(runID string, spec model.StepSpec, state *model.RunState) (map[string]string, error) {
	if len(spec.Operation.Inputs) == 0 {
		return nil, nil
	}
	resolved := map[string]string{}
	keys := make([]string, 0, len(spec.Operation.Inputs))
	for key := range spec.Operation.Inputs {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		value := spec.Operation.Inputs[key]
		ref, ok := workflow.ParseReference(value)
		if !ok {
			resolved[key] = value
			continue
		}
		producer := state.Steps[ref.StepID]
		if producer == nil {
			return nil, fmt.Errorf("%w: unknown producer %s", workflow.ErrInvalidReference, ref.StepID)
		}
		var match *model.ArtifactReference
		for i := range producer.Exports {
			if producer.Exports[i].Name == ref.Export {
				match = &producer.Exports[i]
				break
			}
		}
		if match == nil {
			return nil, fmt.Errorf("%w: export %s not found", workflow.ErrInvalidReference, ref.Export)
		}
		if _, err := e.artifacts.Get(match.ChildRunID, match.AttemptID); err != nil {
			return nil, fmt.Errorf("referenced artifact unavailable: %w", err)
		}
		resolved[key] = fmt.Sprintf("artifact://%s/%s#%s", match.ChildRunID, match.AttemptID, match.Digest)
	}
	return resolved, nil
}

func childFailureReason(state *model.RunState) string {
	if state.FailureStep != "" {
		if step := state.Steps[state.FailureStep]; step != nil && step.Error != "" {
			return state.FailureStep + ": " + step.Error
		}
		return state.FailureStep
	}
	return string(state.Status)
}

func (e *Engine) childRunID(parentRunID, stepID string) string {
	return parentRunID + "/sub/" + stepID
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

// Subgraphs lists the child runs spawned by a run, including child runs that a
// resumed parent took over rather than created.
func (e *Engine) Subgraphs(runID string) ([]model.SubgraphInstance, error) {
	state, err := e.State(runID)
	if err != nil {
		return nil, err
	}
	result := make([]model.SubgraphInstance, 0)
	for _, stepID := range sortedStepIDs(state.Steps) {
		step := state.Steps[stepID]
		if step.ChildRunID != "" {
			result = append(result, model.SubgraphInstance{StepID: stepID, ChildRunID: step.ChildRunID})
		}
	}
	return result, nil
}

func sortedStepIDs(steps map[string]*model.StepState) []string {
	ids := make([]string, 0, len(steps))
	for id := range steps {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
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
