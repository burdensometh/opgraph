package workflow

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"opgraph/model"
	"opgraph/outputs"
)

var (
	ErrEmptyDefinition  = errors.New("workflow definition requires an id and at least one step")
	ErrDuplicateStep    = errors.New("workflow contains a duplicate step id")
	ErrMissingDep       = errors.New("workflow references a missing dependency")
	ErrCycle            = errors.New("workflow contains a dependency cycle")
	ErrInvalidOutput    = errors.New("invalid output declaration")
	ErrInvalidReference = errors.New("invalid output reference")
)

type Graph struct {
	Definition model.Definition
	byID       map[string]model.StepSpec
	topo       []string
	children   map[string][]string
}

func Build(def model.Definition) (*Graph, error) {
	if strings.TrimSpace(def.ID) == "" || len(def.Steps) == 0 {
		return nil, ErrEmptyDefinition
	}
	if def.Version <= 0 {
		return nil, fmt.Errorf("version must be positive")
	}
	g := &Graph{Definition: def, byID: map[string]model.StepSpec{}, children: map[string][]string{}}
	for _, step := range def.Steps {
		if strings.TrimSpace(step.ID) == "" {
			return nil, fmt.Errorf("step id cannot be empty")
		}
		if _, exists := g.byID[step.ID]; exists {
			return nil, fmt.Errorf("%w: %s", ErrDuplicateStep, step.ID)
		}
		if err := validateOperation(step.Operation); err != nil {
			return nil, fmt.Errorf("step %s: %w", step.ID, err)
		}
		if err := validateOutputs(step); err != nil {
			return nil, fmt.Errorf("step %s: %w", step.ID, err)
		}
		g.byID[step.ID] = step
	}
	for _, step := range def.Steps {
		seen := map[string]bool{}
		directDeps := map[string]bool{}
		for _, dep := range step.DependsOn {
			if _, ok := g.byID[dep]; !ok {
				return nil, fmt.Errorf("%w: %s -> %s", ErrMissingDep, step.ID, dep)
			}
			if dep == step.ID || seen[dep] {
				return nil, fmt.Errorf("step %s has invalid dependency %s", step.ID, dep)
			}
			seen[dep] = true
			directDeps[dep] = true
			g.children[dep] = append(g.children[dep], step.ID)
		}
		for _, dep := range step.CompensationDeps {
			if _, ok := g.byID[dep]; !ok {
				return nil, fmt.Errorf("compensation dependency %s -> %s: %w", step.ID, dep, ErrMissingDep)
			}
		}
		if err := validateReferences(step, g.byID, directDeps); err != nil {
			return nil, err
		}
	}
	topo, err := topological(def.Steps, func(s model.StepSpec) []string { return s.DependsOn })
	if err != nil {
		return nil, err
	}
	if _, err := topological(def.Steps, func(s model.StepSpec) []string { return s.CompensationDeps }); err != nil {
		return nil, fmt.Errorf("compensation graph: %w", err)
	}
	g.topo = topo
	for id := range g.children {
		sort.Strings(g.children[id])
	}
	return g, nil
}

func validateOperation(op model.Operation) error {
	switch op.Kind {
	case "write_file", "append_file":
		if strings.TrimSpace(op.Path) == "" {
			return errors.New("file operation requires path")
		}
	case "synthesize":
		if strings.TrimSpace(op.Content) == "" {
			return errors.New("synthesize operation requires content")
		}
	default:
		return fmt.Errorf("unsupported operation kind %q", op.Kind)
	}
	return nil
}

func validateOutputs(step model.StepSpec) error {
	names := map[string]bool{}
	for _, out := range step.Outputs {
		if strings.TrimSpace(out.Name) == "" {
			return fmt.Errorf("%w: output name cannot be empty", ErrInvalidOutput)
		}
		if names[out.Name] {
			return fmt.Errorf("%w: duplicate output %q", ErrInvalidOutput, out.Name)
		}
		names[out.Name] = true
		switch out.Type {
		case model.OutputString, model.OutputInteger, model.OutputDigest:
		default:
			return fmt.Errorf("%w: output %s has unsupported type %q", ErrInvalidOutput, out.Name, out.Type)
		}
		selectorType, ok := outputs.SelectorType(step.Operation.Kind, out.ValueFrom)
		if !ok {
			return fmt.Errorf("%w: output %s selector %q is not available on %s", ErrInvalidOutput, out.Name, out.ValueFrom, step.Operation.Kind)
		}
		if selectorType != out.Type {
			return fmt.Errorf("%w: output %s declares %s but selector %q yields %s", ErrInvalidOutput, out.Name, out.Type, out.ValueFrom, selectorType)
		}
	}
	return nil
}

// validateReferences enforces every interpolation target at definition time:
// the referenced step must be a direct dependency, must exist, must declare
// the named output with a known type, and run-qualified references are
// rejected outright so cross-run binding can never reach an effect.
func validateReferences(step model.StepSpec, byID map[string]model.StepSpec, directDeps map[string]bool) error {
	texts := []string{step.Operation.Path, step.Operation.Content}
	for _, v := range step.Operation.Inputs {
		texts = append(texts, v)
	}
	for _, text := range texts {
		refs, err := outputs.ScanReferences(text)
		if err != nil {
			return fmt.Errorf("step %s: %w", step.ID, &referenceError{inner: err})
		}
		for _, ref := range refs {
			if ref.Run != "" {
				return fmt.Errorf("step %s: %w", step.ID, &referenceError{inner: outputs.ErrCrossRunReference})
			}
			if !directDeps[ref.Step] {
				if _, known := byID[ref.Step]; !known {
					return fmt.Errorf("step %s: %w: unknown step %q", step.ID, ErrInvalidReference, ref.Step)
				}
				return fmt.Errorf("step %s: %w: %s is not a direct dependency", step.ID, ErrInvalidReference, ref.Step)
			}
			upstream := byID[ref.Step]
			var declared *model.OutputSpec
			for i := range upstream.Outputs {
				if upstream.Outputs[i].Name == ref.Output {
					declared = &upstream.Outputs[i]
					break
				}
			}
			if declared == nil {
				return fmt.Errorf("step %s: %w: step %s does not declare output %q", step.ID, ErrInvalidReference, ref.Step, ref.Output)
			}
		}
	}
	return nil
}

func topological(steps []model.StepSpec, deps func(model.StepSpec) []string) ([]string, error) {
	indegree := map[string]int{}
	children := map[string][]string{}
	for _, step := range steps {
		indegree[step.ID] = len(deps(step))
		for _, dep := range deps(step) {
			children[dep] = append(children[dep], step.ID)
		}
	}
	ready := make([]string, 0)
	for id, degree := range indegree {
		if degree == 0 {
			ready = append(ready, id)
		}
	}
	sort.Strings(ready)
	result := make([]string, 0, len(steps))
	for len(ready) > 0 {
		id := ready[0]
		ready = ready[1:]
		result = append(result, id)
		for _, child := range children[id] {
			indegree[child]--
			if indegree[child] == 0 {
				ready = append(ready, child)
				sort.Strings(ready)
			}
		}
	}
	if len(result) != len(steps) {
		return nil, ErrCycle
	}
	return result, nil
}

// referenceError wraps a definition-time reference problem while keeping the
// underlying outputs sentinel (for example ErrCrossRunReference) discoverable
// through errors.Is alongside ErrInvalidReference.
type referenceError struct {
	inner error
}

func (e *referenceError) Error() string { return fmt.Sprintf("%v: %v", ErrInvalidReference, e.inner) }
func (e *referenceError) Unwrap() []error {
	return []error{ErrInvalidReference, e.inner}
}

func (g *Graph) Step(id string) (model.StepSpec, bool) { s, ok := g.byID[id]; return s, ok }
func (g *Graph) Topological() []string                 { return append([]string(nil), g.topo...) }

func (g *Graph) ReverseTopological() []string {
	result := append([]string(nil), g.topo...)
	for i, j := 0, len(result)-1; i < j; i, j = i+1, j-1 {
		result[i], result[j] = result[j], result[i]
	}
	return result
}

func (g *Graph) Ancestors(id string) map[string]bool {
	result := map[string]bool{}
	var visit func(string)
	visit = func(current string) {
		step, ok := g.byID[current]
		if !ok {
			return
		}
		for _, dep := range step.DependsOn {
			if !result[dep] {
				result[dep] = true
				visit(dep)
			}
		}
	}
	visit(id)
	return result
}

func (g *Graph) Children(id string) []string { return append([]string(nil), g.children[id]...) }

func Snapshot(def model.Definition) ([]byte, string, error) {
	if _, err := Build(def); err != nil {
		return nil, "", err
	}
	b, err := json.MarshalIndent(def, "", "  ")
	if err != nil {
		return nil, "", err
	}
	sum := sha256.Sum256(b)
	return b, hex.EncodeToString(sum[:]), nil
}
