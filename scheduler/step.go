package scheduler

import (
	"context"
	"errors"
	"time"

	"opgraph/attempts"
	"opgraph/compensation"
	"opgraph/model"
	"opgraph/outputs"
	"opgraph/workflow"
)

// maxAttempts resolves the retry budget: unset or non-positive means a single
// attempt, matching definitions written before retries existed.
func maxAttempts(spec model.StepSpec) int {
	if spec.MaxAttempts <= 0 {
		return 1
	}
	return spec.MaxAttempts
}

// runStep drives one step to a terminal state: retrying pre-effect failures
// with fresh attempt identities (which publish fresh output revisions on
// success), reconciling ambiguous after-effect crashes under the original
// identity, and compensating the ancestor closure when retries are exhausted.
// The booleans report a terminal failure and an interrupted (ambiguous) run:
// an interruption must return to the caller without applying any run-level
// terminal event, exactly as the pre-retry executor did.
func (e *Engine) runStep(ctx context.Context, runID string, g *workflow.Graph, state *model.RunState, spec model.StepSpec) (next *model.RunState, failed, interrupted bool, err error) {
	stepID := spec.ID
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			s, errState := e.State(runID)
			return s, false, true, errState
		}
		stepState := state.Steps[stepID]

		// An ambiguous attempt left in "running" is reconciled under its own
		// identity: the frozen input snapshot is reused, never re-resolved.
		if stepState.Status == model.StepRunning && stepState.AttemptID != "" {
			reconciled, reconcileErr := e.reconcileInFlight(runID, spec, state)
			if reconcileErr != nil {
				return state, false, false, reconcileErr
			}
			if reconciled {
				s, errState := e.State(runID)
				return s, false, false, errState
			}
			// Probe found no receipt: the attempt died before its effect. It
			// falls through to the retry logic below.
		}

		if stepState.Attempts >= maxAttempts(spec) {
			s, failErr := e.failAndCompensate(runID, g, state, stepID)
			return s, true, false, failErr
		}

		attemptID, idErr := randomID(stepID)
		if idErr != nil {
			return nil, false, false, idErr
		}
		if _, err := e.journal.Append(runID, "step_started", stepID, attemptID, nil); err != nil {
			return nil, false, false, err
		}
		// Re-project so the attempt ordinal (and thus the revision number)
		// counts this attempt.
		state, err = e.State(runID)
		if err != nil {
			return nil, false, false, err
		}
		// Bind inputs before any effect. A failure here never touched a
		// resource, so it is retried like any other pre-effect failure.
		input, bindErr := BindAttemptInputs(spec, runID, attemptID, state, time.Now().UTC())
		if bindErr != nil {
			_, _ = e.journal.Append(runID, "step_failed", stepID, attemptID, map[string]string{"error": bindErr.Error()})
			state, _ = e.State(runID)
			continue
		}
		if _, err := e.journal.Append(runID, "inputs_bound", stepID, attemptID, input); err != nil {
			return nil, false, false, err
		}

		// Execute the resolved operation, not the raw spec: the effect must
		// read exactly the interpolated values captured in the frozen snapshot.
		resolvedSpec := spec
		resolvedSpec.Operation = input.Operation
		binding, execErr := e.executor.Execute(ctx, runID, resolvedSpec, attemptID, input)
		if errors.Is(execErr, attempts.ErrInjectedAfterEffect) {
			s, errState := e.State(runID)
			return s, false, true, errState
		}
		if execErr != nil {
			_, _ = e.journal.Append(runID, "step_failed", stepID, attemptID, map[string]string{"error": execErr.Error()})
			state, _ = e.State(runID)
			continue
		}
		if err := e.publishSuccess(runID, spec, state, attemptID, input, binding); err != nil {
			return nil, false, false, err
		}
		s, err := e.State(runID)
		return s, false, false, err
	}
}

// reconcileInFlight probes an ambiguous attempt. It returns true when the
// effect was found and the step was driven to success, or false when no
// attempt receipt exists and the caller may retry.
func (e *Engine) reconcileInFlight(runID string, spec model.StepSpec, state *model.RunState) (bool, error) {
	stepID := spec.ID
	attemptID := state.Steps[stepID].AttemptID
	record, probeErr := e.executor.Probe(runID, attemptID)
	if probeErr != nil {
		return false, nil
	}
	if record.StepID != stepID {
		return false, attempts.ErrAttemptConflict
	}
	if record.Binding == nil {
		// The receipt records a pre-effect failure even though the journal
		// still says running. Treat the attempt as exhausted of its effect and
		// let the caller retry with a new identity.
		return false, nil
	}
	// Snapshot freeze: reuse the exact inputs_bound event instead of
	// re-resolving against revisions that may have changed meanwhile.
	var input *model.AttemptInput
	if frozen, ok := state.Steps[stepID].Inputs[attemptID]; ok {
		if err := VerifyFrozenInput(runID, frozen, state); err != nil {
			return false, err
		}
		input = &frozen
	}
	if stateRevision(state, stepID, attemptID) == nil {
		if err := e.publishRevision(runID, spec, state, attemptID, input, *record.Binding); err != nil {
			return false, err
		}
		// Re-project so a second resume after another crash observes the
		// already-published revision and skips it instead of duplicating it.
		fresh, err := e.State(runID)
		if err != nil {
			return false, err
		}
		state = fresh
	}
	if _, err := e.journal.Append(runID, "effect_reconciled", stepID, attemptID, record.Binding); err != nil {
		return false, err
	}
	if _, err := e.journal.Append(runID, "step_succeeded", stepID, attemptID, nil); err != nil {
		return false, err
	}
	return true, nil
}

// publishSuccess records the effect, publishes the typed output revision
// (skipping duplicates after recovery) and marks the step succeeded.
func (e *Engine) publishSuccess(runID string, spec model.StepSpec, state *model.RunState, attemptID string, input *model.AttemptInput, binding model.Binding) error {
	if err := e.publishRevision(runID, spec, state, attemptID, input, binding); err != nil {
		return err
	}
	if _, err := e.journal.Append(runID, "effect_applied", spec.ID, attemptID, binding); err != nil {
		return err
	}
	if _, err := e.journal.Append(runID, "step_succeeded", spec.ID, attemptID, nil); err != nil {
		return err
	}
	return nil
}

// publishRevision builds the immutable output revision from the effect's
// intrinsic fields and appends it exactly once per attempt. A type mismatch
// surfaces here, before the step is acknowledged as succeeded.
func (e *Engine) publishRevision(runID string, spec model.StepSpec, state *model.RunState, attemptID string, input *model.AttemptInput, binding model.Binding) error {
	if existing := stateRevision(state, spec.ID, attemptID); existing != nil {
		return nil
	}
	op := spec.Operation
	if input != nil {
		op = input.Operation
	}
	revision, err := outputs.BuildRevision(spec, runID, attemptID, revisionNumber(state, spec.ID, attemptID), buildIntrinsics(op, binding), time.Now().UTC())
	if err != nil {
		return err
	}
	if _, err := e.journal.Append(runID, "output_published", spec.ID, attemptID, revision); err != nil {
		return err
	}
	return nil
}

// revisionNumber derives the revision number from the attempt ordinal so a
// retry on the second attempt always yields revision 2. The state passed in
// already includes the current attempt's step_started event.
func revisionNumber(state *model.RunState, stepID, attemptID string) int {
	step := state.Steps[stepID]
	if step == nil || step.Attempts <= 0 {
		return 1
	}
	return step.Attempts
}

func stateRevision(state *model.RunState, stepID, attemptID string) *model.OutputRevision {
	step := state.Steps[stepID]
	if step != nil && step.Output != nil && step.Output.AttemptID == attemptID {
		return step.Output
	}
	return nil
}

// failAndCompensate records the terminal failure and compensates every
// succeeded ancestor in reverse topological order, keeping independent
// branches intact.
func (e *Engine) failAndCompensate(runID string, g *workflow.Graph, state *model.RunState, stepID string) (*model.RunState, error) {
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
	return e.State(runID)
}
