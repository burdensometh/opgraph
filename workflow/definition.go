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
)

var (
	ErrEmptyDefinition = errors.New("workflow definition requires an id and at least one step")
	ErrDuplicateStep   = errors.New("workflow contains a duplicate step id")
	ErrMissingDep      = errors.New("workflow references a missing dependency")
	ErrCycle           = errors.New("workflow contains a dependency cycle")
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
		g.byID[step.ID] = step
	}
	for _, step := range def.Steps {
		seen := map[string]bool{}
		for _, dep := range step.DependsOn {
			if _, ok := g.byID[dep]; !ok {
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

// Boundaries returns the step IDs declared as commit boundaries, in
// topological order. Each boundary is the durable commit point for its
// transitive dependency closure.
func (g *Graph) Boundaries() []string {
	result := make([]string, 0)
	for _, id := range g.topo {
		if g.byID[id].CommitBoundary {
			result = append(result, id)
		}
	}
	return result
}

// BoundaryClosure returns the boundary step itself plus every transitive
// DependsOn predecessor: the full set of steps protected once the boundary
// commit marker is durable.
func (g *Graph) BoundaryClosure(boundaryID string) []string {
	if _, ok := g.byID[boundaryID]; !ok {
		return nil
	}
	closure := g.Ancestors(boundaryID)
	closure[boundaryID] = true
	result := make([]string, 0, len(closure))
	for id := range closure {
		result = append(result, id)
	}
	sort.Strings(result)
	return result
}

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
