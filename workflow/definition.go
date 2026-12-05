package workflow

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"opgraph/model"
)

var (
	ErrEmptyDefinition   = errors.New("workflow definition requires an id and at least one step")
	ErrDuplicateStep     = errors.New("workflow contains a duplicate step id")
	ErrMissingDep        = errors.New("workflow references a missing dependency")
	ErrCycle             = errors.New("workflow contains a dependency cycle")
	ErrNestedCycle       = errors.New("workflow contains a nested subgraph recursion cycle")
	ErrInvalidSubgraph   = errors.New("invalid subgraph step")
	ErrInvalidExport     = errors.New("invalid subgraph export declaration")
	ErrInvalidReference  = errors.New("invalid artifact reference")
	ErrUnsupportedPolicy = errors.New("unsupported subgraph failure policy")
)

// maxSubgraphDepth bounds definition nesting so a runaway document cannot
// exhaust the validator stack.
const maxSubgraphDepth = 16

// refPrefix marks operation input values that resolve to subgraph exports.
const refPrefix = "ref:"

type Graph struct {
	Definition model.Definition
	byID       map[string]model.StepSpec
	topo       []string
	children   map[string][]string
}

func Build(def model.Definition) (*Graph, error) {
	return build(def, nil, 0)
}

func build(def model.Definition, activePath map[string]bool, depth int) (*Graph, error) {
	if depth > maxSubgraphDepth {
		return nil, fmt.Errorf("%w: nesting exceeds depth %d", ErrNestedCycle, maxSubgraphDepth)
	}
	if strings.TrimSpace(def.ID) == "" || len(def.Steps) == 0 {
		return nil, ErrEmptyDefinition
	}
	if def.Version <= 0 {
		return nil, fmt.Errorf("version must be positive")
	}
	// A definition identity already on the active invocation path means this
	// subgraph would re-enter a graph that is still running: reject before
	// execution starts. Sibling invocations share no path entry and stay allowed.
	identity := definitionIdentity(def)
	if activePath[identity] {
		return nil, fmt.Errorf("%w: definition %q is already an ancestor graph", ErrNestedCycle, def.ID)
	}
	g := &Graph{Definition: def, byID: map[string]model.StepSpec{}, children: map[string][]string{}}
	for _, step := range def.Steps {
		if strings.TrimSpace(step.ID) == "" {
			return nil, fmt.Errorf("step id cannot be empty")
		}
		if _, exists := g.byID[step.ID]; exists {
			return nil, fmt.Errorf("%w: %s", ErrDuplicateStep, step.ID)
		}
		if err := validateOperation(step); err != nil {
			return nil, fmt.Errorf("step %s: %w", step.ID, err)
		}
		g.byID[step.ID] = step
	}
	// Subgraphs are independent graphs; validate them recursively before any
	// parent-level wiring can reference their exports. Each sibling receives the
	// same parent path, so a shared sibling definition is allowed while a true
	// re-entry of an active ancestor is rejected.
	for _, step := range def.Steps {
		if step.Operation.Kind != "subgraph" {
			continue
		}
		spec := step.Subgraph
		if spec == nil {
			return nil, fmt.Errorf("step %s: %w: subgraph spec is required", step.ID, ErrInvalidSubgraph)
		}
		if err := validateSubgraph(step.ID, spec); err != nil {
			return nil, err
		}
		childPath := cloneWith(activePath, identity)
		if _, err := build(spec.Definition, childPath, depth+1); err != nil {
			return nil, fmt.Errorf("step %s: %w", step.ID, err)
		}
	}
	for _, step := range def.Steps {
		seen := map[string]bool{}
		for _, dep := range step.DependsOn {
			if _, ok := g.byID[dep]; !ok {
				// Dependencies must resolve inside the same definition. A
				// reference to a grandchild or an ancestor step is a cross-layer
				// illegal dependency and is rejected before execution.
				return nil, fmt.Errorf("%w: %s -> %s", ErrMissingDep, step.ID, dep)
			}
			if dep == step.ID || seen[dep] {
				return nil, fmt.Errorf("step %s has invalid dependency %s", step.ID, dep)
			}
			seen[dep] = true
			g.children[dep] = append(g.children[dep], step.ID)
		}
		for _, dep := range step.CompensationDeps {
			if _, ok := g.byID[dep]; !ok {
				return nil, fmt.Errorf("compensation dependency %s -> %s: %w", step.ID, dep, ErrMissingDep)
			}
		}
		if err := validateInputReferences(step, g.byID); err != nil {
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

func validateSubgraph(stepID string, spec *model.SubgraphSpec) error {
	if strings.TrimSpace(spec.Definition.ID) == "" {
		return fmt.Errorf("step %s: %w: child definition requires an id", stepID, ErrInvalidSubgraph)
	}
	switch spec.FailurePolicy {
	case "", model.SubgraphPolicyInternal, model.SubgraphPolicyEscalate:
	default:
		return fmt.Errorf("step %s: %w: %q", stepID, ErrUnsupportedPolicy, spec.FailurePolicy)
	}
	exportNames := map[string]bool{}
	for _, export := range spec.Exports {
		if strings.TrimSpace(export.Name) == "" || strings.TrimSpace(export.FromStep) == "" {
			return fmt.Errorf("step %s: %w: export name and source step are required", stepID, ErrInvalidExport)
		}
		if exportNames[export.Name] {
			return fmt.Errorf("step %s: %w: duplicate export %q", stepID, ErrInvalidExport, export.Name)
		}
		exportNames[export.Name] = true
		found := false
		for _, childStep := range spec.Definition.Steps {
			if childStep.ID == export.FromStep {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("step %s: %w: export %q references missing child step %q", stepID, ErrInvalidExport, export.Name, export.FromStep)
		}
	}
	return nil
}

// validateInputReferences ensures "ref:<step>.<export>" inputs only consume
// exports declared by an upstream subgraph step of the same graph.
func validateInputReferences(step model.StepSpec, byID map[string]model.StepSpec) error {
	for key, value := range step.Operation.Inputs {
		ref, ok := ParseReference(value)
		if !ok {
			continue
		}
		producer, exists := byID[ref.StepID]
		if !exists {
			return fmt.Errorf("step %s input %q: %w: unknown producer step %q", step.ID, key, ErrInvalidReference, ref.StepID)
		}
		if producer.Operation.Kind != "subgraph" || producer.Subgraph == nil {
			return fmt.Errorf("step %s input %q: %w: step %q is not a subgraph", step.ID, key, ErrInvalidReference, ref.StepID)
		}
		declared := false
		for _, export := range producer.Subgraph.Exports {
			if export.Name == ref.Export {
				declared = true
				break
			}
		}
		if !declared {
			return fmt.Errorf("step %s input %q: %w: subgraph %q does not export %q", step.ID, key, ErrInvalidReference, ref.StepID, ref.Export)
		}
		if !contains(step.DependsOn, ref.StepID) {
			return fmt.Errorf("step %s input %q: %w: must declare %q in depends_on before consuming its export", step.ID, key, ErrInvalidReference, ref.StepID)
		}
	}
	return nil
}

// Reference is the parsed form of an "ref:<stepID>.<export>" input value.
type Reference struct {
	StepID string
	Export string
}

func ParseReference(value string) (Reference, bool) {
	if !strings.HasPrefix(value, refPrefix) {
		return Reference{}, false
	}
	body := strings.TrimPrefix(value, refPrefix)
	stepID, export, ok := strings.Cut(body, ".")
	if !ok || strings.TrimSpace(stepID) == "" || strings.TrimSpace(export) == "" {
		return Reference{}, false
	}
	return Reference{StepID: stepID, Export: export}, true
}

func contains(items []string, want string) bool {
	for _, item := range items {
		if item == want {
			return true
		}
	}
	return false
}

func cloneWith(parent map[string]bool, hash string) map[string]bool {
	result := make(map[string]bool, len(parent)+1)
	for k := range parent {
		result[k] = true
	}
	result[hash] = true
	return result
}

func definitionIdentity(def model.Definition) string {
	return def.ID + "@v" + strconv.Itoa(def.Version)
}

func validateOperation(step model.StepSpec) error {
	op := step.Operation
	switch op.Kind {
	case "write_file", "append_file":
		if strings.TrimSpace(op.Path) == "" {
			return errors.New("file operation requires path")
		}
	case "synthesize":
		if strings.TrimSpace(op.Content) == "" {
			return errors.New("synthesize operation requires content")
		}
	case "subgraph":
		if step.Subgraph == nil {
			return fmt.Errorf("%w: subgraph spec is required", ErrInvalidSubgraph)
		}
		return nil
	default:
		return fmt.Errorf("unsupported operation kind %q", op.Kind)
	}
	if step.Subgraph != nil {
		return fmt.Errorf("step %s: subgraph spec is only valid for operation kind %q", step.ID, "subgraph")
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
