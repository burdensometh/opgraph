package scheduler

import (
	"fmt"
	"sort"
	"time"

	"opgraph/model"
	"opgraph/outputs"
)

// BindInputsError marks failures that happen before any effect: the input
// snapshot could not be assembled, so the attempt must not touch a resource.
type BindInputsError struct {
	StepID string
	Err    error
}

func (e *BindInputsError) Error() string {
	return fmt.Sprintf("step %s input binding: %v", e.StepID, e.Err)
}
func (e *BindInputsError) Unwrap() error { return e.Err }

// resolvedRef pairs a pinned reference with the canonical text that was
// actually interpolated, so the snapshot can explain each read without
// re-resolving anything after a crash.
type resolvedRef struct {
	pin       model.InputRef
	canonical string
}

// lookup builds a revision-backed resolver over the projected run state. It
// enforces same-run binding and surfaces missing outputs as
// outputs.ErrMissingOutput without producing a value.
func lookup(runID string, state *model.RunState) func(outputs.Ref) (resolvedRef, error) {
	return func(ref outputs.Ref) (resolvedRef, error) {
		if ref.Run != "" {
			return resolvedRef{}, outputs.ErrCrossRunReference
		}
		step := state.Steps[ref.Step]
		if step == nil || step.Output == nil {
			return resolvedRef{}, fmt.Errorf("%w: %s.%s", outputs.ErrMissingOutput, ref.Step, ref.Output)
		}
		value, ok := step.Output.Values[ref.Output]
		if !ok {
			return resolvedRef{}, fmt.Errorf("%w: %s.%s", outputs.ErrMissingOutput, ref.Step, ref.Output)
		}
		digest, err := outputs.ValueDigest(value)
		if err != nil {
			return resolvedRef{}, err
		}
		canonical, err := outputs.Canonical(value)
		if err != nil {
			return resolvedRef{}, err
		}
		return resolvedRef{
			canonical: canonical,
			pin: model.InputRef{
				RunID:       runID,
				StepID:      ref.Step,
				Output:      ref.Output,
				AttemptID:   step.Output.AttemptID,
				Revision:    step.Output.Revision,
				Type:        value.Type,
				ValueDigest: digest,
			},
		}, nil
	}
}

// render interpolates one field. It uses the typed resolver directly so the
// same call both validates the reference and records the exact text read.
func render(text string, resolve func(outputs.Ref) (resolvedRef, error)) (string, []resolvedRef, error) {
	var resolved []resolvedRef
	var out []byte
	for {
		start := indexToken(text)
		if start < 0 {
			out = append(out, text...)
			break
		}
		out = append(out, text[:start]...)
		rest := text[start+2:]
		end := closeBrace(rest)
		if end < 0 {
			return "", nil, fmt.Errorf("%w: %s", outputs.ErrMalformedReference, text[start:])
		}
		ref, err := outputs.ParseRef(rest[:end])
		if err != nil {
			return "", nil, err
		}
		r, err := resolve(ref)
		if err != nil {
			return "", nil, err
		}
		out = append(out, r.canonical...)
		resolved = append(resolved, r)
		text = rest[end+1:]
	}
	return string(out), resolved, nil
}

func indexToken(s string) int {
	for i := 0; i+1 < len(s); i++ {
		if s[i] == '$' && s[i+1] == '{' {
			return i
		}
	}
	return -1
}

func closeBrace(s string) int {
	for i := 0; i < len(s); i++ {
		if s[i] == '}' {
			return i
		}
	}
	return -1
}

// BindAttemptInputs resolves every interpolation expression of a step against
// the current revision catalogue and returns the frozen input snapshot for
// the new attempt. All checks run before the executor is invoked, so a missing
// output, a type mismatch or a cross-run reference fails the effect.
func BindAttemptInputs(spec model.StepSpec, runID, attemptID string, state *model.RunState, now time.Time) (*model.AttemptInput, error) {
	resolve := lookup(runID, state)
	resolvedOp := spec.Operation
	pins := map[string]resolvedRef{}
	order := make([]string, 0)

	bindField := func(text string) (string, error) {
		value, refs, err := render(text, resolve)
		if err != nil {
			return "", err
		}
		for _, r := range refs {
			key := r.pin.StepID + "." + r.pin.Output
			if _, exists := pins[key]; !exists {
				pins[key] = r
				order = append(order, key)
			}
		}
		return value, nil
	}

	var err error
	if resolvedOp.Path, err = bindField(resolvedOp.Path); err != nil {
		return nil, &BindInputsError{StepID: spec.ID, Err: err}
	}
	if resolvedOp.Content, err = bindField(resolvedOp.Content); err != nil {
		return nil, &BindInputsError{StepID: spec.ID, Err: err}
	}
	if len(resolvedOp.Inputs) > 0 {
		keys := make([]string, 0, len(resolvedOp.Inputs))
		for key := range resolvedOp.Inputs {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		renderedInputs := make(map[string]string, len(resolvedOp.Inputs))
		for _, key := range keys {
			renderedInputs[key], err = bindField(resolvedOp.Inputs[key])
			if err != nil {
				return nil, &BindInputsError{StepID: spec.ID, Err: err}
			}
		}
		resolvedOp.Inputs = renderedInputs
	}
	sort.Strings(order)
	allRefs := make([]model.InputRef, 0, len(order))
	values := make(map[string]string, len(order))
	for _, key := range order {
		allRefs = append(allRefs, pins[key].pin)
		values[key] = pins[key].canonical
	}
	return &model.AttemptInput{
		AttemptID: attemptID,
		Refs:      allRefs,
		Values:    values,
		Operation: resolvedOp,
		BoundAt:   now.UTC(),
	}, nil
}

// VerifyFrozenInput re-checks a persisted input snapshot after recovery: every
// pin must still name this run and a value digest must still match the
// referenced revision. A mismatch fails before the attempt is handed back to
// the executor, so recovery never silently reads a different input version.
func VerifyFrozenInput(runID string, input model.AttemptInput, state *model.RunState) error {
	if input.AttemptID == "" {
		return fmt.Errorf("frozen input snapshot is missing its attempt identity")
	}
	for _, pin := range input.Refs {
		if pin.RunID != runID {
			return fmt.Errorf("%w: snapshot for %s references run %s", outputs.ErrCrossRunReference, input.AttemptID, pin.RunID)
		}
		step := state.Steps[pin.StepID]
		if step == nil || step.Output == nil {
			return fmt.Errorf("%w: %s.%s is no longer available", outputs.ErrMissingOutput, pin.StepID, pin.Output)
		}
		value, ok := step.Output.Values[pin.Output]
		if !ok {
			return fmt.Errorf("%w: %s.%s", outputs.ErrMissingOutput, pin.StepID, pin.Output)
		}
		digest, err := outputs.ValueDigest(value)
		if err != nil {
			return err
		}
		if digest != pin.ValueDigest || value.Type != pin.Type {
			return fmt.Errorf("%w: %s.%s changed after snapshot %s", outputs.ErrTypeMismatch, pin.StepID, pin.Output, input.AttemptID)
		}
	}
	return nil
}

// buildIntrinsics collects the intrinsic result fields exposed to value_from.
func buildIntrinsics(op model.Operation, binding model.Binding) outputs.Intrinsics {
	return outputs.Intrinsics{
		Kind:    op.Kind,
		Path:    binding.Path,
		Content: op.Content,
		Digest:  binding.Digest,
		Size:    binding.Size,
	}
}
