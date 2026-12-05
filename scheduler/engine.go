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
	ErrRunExists             = errors.New("run already exists")
	ErrRunNotFound           = errors.New("run not found")
	ErrDefinitionDrift       = errors.New("stored definition hash does not match the run")
	ErrRunTerminal           = errors.New("run already reached a terminal state and cannot be migrated")
	ErrRevisionAlreadyActive = errors.New("target revision is already the active definition of this run")
)

type Engine struct {
	root        string
	journal     *recovery.Journal
	leases      *recovery.LeaseStore
	artifacts   *artifacts.Store
	executor    *attempts.Executor
	compensator *compensation.Manager
	registry    *recovery.DefinitionRegistry
	mu          sync.Mutex
}

func Open(root string, faults attempts.FaultInjector) (*Engine, error) {
	if root == "" {
		return nil, errors.New("engine root is required")
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	stateRoot := filepath.Join(root, "state")
	journal, err := recovery.NewJournal(stateRoot)
	if err != nil {
		return nil, err
	}
	registry, err := recovery.NewDefinitionRegistry(stateRoot)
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
	return &Engine{root: root, journal: journal, leases: recovery.NewLeaseStore(stateRoot), artifacts: artifactStore, executor: executor, compensator: manager, registry: registry}, nil
}

// PublishDefinition stores a validated definition revision in the global
// registry. Publishing creates a new version; existing runs are untouched.
func (e *Engine) PublishDefinition(def model.Definition) (string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	snapshot, hash, err := workflow.Snapshot(def)
	if err != nil {
		return "", err
	}
	if err := e.registry.Publish(def.ID, def.Version, snapshot); err != nil {
		return "", err
	}
	return hash, nil
}

// DefinitionRevision returns one published revision of a definition.
func (e *Engine) DefinitionRevision(definitionID string, version int) (model.Definition, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.loadPublished(definitionID, version)
}

// DefinitionVersions returns the published versions of a definition.
func (e *Engine) DefinitionVersions(definitionID string) ([]int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.registry.Versions(definitionID)
}

func (e *Engine) loadPublished(definitionID string, version int) (model.Definition, error) {
	b, err := e.registry.Load(definitionID, version)
	if err != nil {
		return model.Definition{}, err
	}
	var def model.Definition
	if err := json.Unmarshal(b, &def); err != nil {
		return model.Definition{}, err
	}
	return def, nil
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
	if err := e.registry.Publish(def.ID, def.Version, snapshot); err != nil {
		return nil, err
	}
	if err := e.journal.SaveDefinition(runID, snapshot); err != nil {
		return nil, err
	}
	if _, err := e.journal.Append(runID, "run_created", "", "", createdData{DefinitionID: def.ID, DefinitionVersion: def.Version, DefinitionHash: hash}); err != nil {
		return nil, err
	}
	events, _ := e.journal.Replay(runID)
	return project(runID, g, events, hash, nil)
}

// MigrateRun moves an in-flight run onto a new definition revision under an
// explicit revision map. Compatible renames continue to execute; contract
// changes on steps that already produced effects are rejected before any new
// effect. The operation is idempotent: retrying after an interrupted migration
// neither rewrites events nor rebinds artifacts.
func (e *Engine) MigrateRun(runID string, newDef model.Definition, revision model.RevisionMap) (*model.RunState, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	g, hash, aliases, err := e.loadGraph(runID)
	if err != nil {
		return nil, err
	}
	oldDef := g.Definition
	if newDef.ID != oldDef.ID {
		return nil, fmt.Errorf("definition id cannot change during migration: %s -> %s", oldDef.ID, newDef.ID)
	}
	if newDef.Version < oldDef.Version {
		return nil, fmt.Errorf("new revision %d must not be older than active revision %d", newDef.Version, oldDef.Version)
	}
	events, replayErr := e.journal.Replay(runID)
	if replayErr != nil && !errors.Is(replayErr, recovery.ErrTruncatedTail) {
		return nil, replayErr
	}
	state, err := project(runID, g, events, hash, aliases)
	if err != nil {
		return nil, err
	}
	if newDef.Version == oldDef.Version {
		// Idempotent retry of an interrupted migration: the migration event
		// already moved the run to this revision, so return the state as-is.
		_, newHash, hashErr := workflow.Snapshot(newDef)
		if hashErr == nil && newHash == hash {
			return state, nil
		}
		return nil, fmt.Errorf("%w: revision %d already active", ErrRevisionAlreadyActive, newDef.Version)
	}
	switch state.Status {
	case model.RunCompleted, model.RunCompensated, model.RunManual, model.RunFailed:
		return nil, fmt.Errorf("%w: %s", ErrRunTerminal, state.Status)
	}
	newGraph, err := workflow.Build(newDef)
	if err != nil {
		return nil, err
	}
	newSnapshot, newHash, err := workflow.Snapshot(newDef)
	if err != nil {
		return nil, err
	}
	mapping, err := workflow.EffectiveRevisionMap(oldDef, newDef, revision)
	if err != nil {
		return nil, err
	}
	// Historical events carry the ids used when each event was emitted. On a
	// second or later migration the alias chain resolves those original ids to
	// the currently active revision's ids, so the compatibility check sees the
	// same identity space as oldDef.
	activeStepEvents := map[string]bool{}
	for _, event := range events {
		if event.StepID == "" {
			continue
		}
		activeID := event.StepID
		if resolved, ok := aliases[event.StepID]; ok && resolved != "" {
			activeID = resolved
		}
		if _, exists := g.Step(activeID); exists {
			activeStepEvents[activeID] = true
		}
	}
	if err := workflow.CheckRevision(g, newGraph, mapping, activeStepEvents); err != nil {
		return nil, err
	}
	// Every step carrying live state must resolve to an identity in the new
	// graph. State is still keyed by the currently active revision's ids; the
	// mapping translates ids that this revision renames.
	for stepID, step := range state.Steps {
		if step.Status == model.StepPending {
			continue
		}
		target := stepID
		if mapped, ok := mapping[stepID]; ok {
			target = mapped
		}
		if target == "" {
			return nil, fmt.Errorf("%w: step %s has state but was removed in revision %d", workflow.ErrRevisionTarget, stepID, newDef.Version)
		}
		if _, ok := newGraph.Step(target); !ok {
			return nil, fmt.Errorf("%w: step %s has state but no identity in revision %d", workflow.ErrRevisionTarget, stepID, newDef.Version)
		}
	}
	// Durable snapshot first, journal event second, global registry last. A
	// crash between snapshot and event leaves an orphan snapshot only: the
	// missing event makes a retry a no-op and no event or binding is rewritten.
	if err := e.journal.SaveDefinitionVersion(runID, newDef.Version, newSnapshot); err != nil {
		return nil, err
	}
	payload := migrationData{
		DefinitionID:      newDef.ID,
		DefinitionVersion: newDef.Version,
		DefinitionHash:    newHash,
		FromVersion:       oldDef.Version,
		Mapping:           mapping,
	}
	if err := e.appendMigrationOnce(runID, payload); err != nil {
		return nil, err
	}
	// Registry failure after the durable migration event is retried safely:
	// Publish is idempotent for identical snapshots.
	if err := e.registry.Publish(newDef.ID, newDef.Version, newSnapshot); err != nil {
		return nil, err
	}
	return e.loadState(runID)
}

// appendMigrationOnce makes the journal append idempotent across retries. If
// the exact migration was already recorded (the earlier attempt crashed after
// appending), no second event is written.
func (e *Engine) appendMigrationOnce(runID string, payload migrationData) error {
	events, err := e.journal.Replay(runID)
	if err != nil && !errors.Is(err, recovery.ErrTruncatedTail) {
		return err
	}
	for _, event := range events {
		if event.Type != "definition_migrated" {
			continue
		}
		var existing migrationData
		if json.Unmarshal(event.Data, &existing) == nil && existing.DefinitionVersion == payload.DefinitionVersion && existing.DefinitionHash == payload.DefinitionHash {
			return nil
		}
	}
	_, err = e.journal.Append(runID, "definition_migrated", "", "", payload)
	return err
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
	g, hash, aliases, err := e.loadGraph(runID)
	if err != nil {
		return nil, err
	}
	events, replayErr := e.journal.Replay(runID)
	if replayErr != nil && !errors.Is(replayErr, recovery.ErrTruncatedTail) {
		return nil, replayErr
	}
	state, err := project(runID, g, events, hash, aliases)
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
	state, err = e.loadState(runID)
	if err != nil {
		return nil, err
	}
	for _, stepID := range g.Topological() {
		if err := ctx.Err(); err != nil {
			return e.loadState(runID)
		}
		stepState := state.Steps[stepID]
		if stepState.Status == model.StepSucceeded || stepState.Status == model.StepCompensated || stepState.Status == model.StepManual || stepState.Status == model.StepSkipped {
			continue
		}
		spec, _ := g.Step(stepID)
		ready, blocked := dependencies(state, spec)
		if blocked {
			_, _ = e.journal.Append(runID, "step_skipped", stepID, "", map[string]string{"reason": "dependency did not succeed"})
			state, _ = e.loadState(runID)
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
				state, _ = e.loadState(runID)
				continue
			}
		}
		binding, execErr := e.executor.Execute(ctx, runID, spec, attemptID)
		if errors.Is(execErr, attempts.ErrInjectedAfterEffect) {
			return e.loadState(runID)
		}
		if execErr != nil {
			_, _ = e.journal.Append(runID, "step_failed", stepID, attemptID, map[string]string{"error": execErr.Error()})
			state, _ = e.loadState(runID)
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
					return e.loadState(runID)
				}
				_, _ = e.journal.Append(runID, "compensation_completed", compensateID, candidate.AttemptID, receipt)
			}
			state, _ = e.loadState(runID)
			continue
		}
		if _, err := e.journal.Append(runID, "effect_applied", stepID, attemptID, binding); err != nil {
			return nil, err
		}
		if _, err := e.journal.Append(runID, "step_succeeded", stepID, attemptID, nil); err != nil {
			return nil, err
		}
		state, _ = e.loadState(runID)
	}
	manual := state.Status == model.RunManual
	if manual {
		_, err = e.journal.Append(runID, "run_failed", "", "", map[string]string{"reason": "manual compensation required"})
	} else if state.FailureStep != "" {
		_, err = e.journal.Append(runID, "run_compensated", "", "", nil)
	} else {
		_, err = e.journal.Append(runID, "run_completed", "", "", nil)
	}
	if err != nil {
		return nil, err
	}
	return e.loadState(runID)
}

func dependencies(state *model.RunState, spec model.StepSpec) (ready, blocked bool) {
	for _, dep := range spec.DependsOn {
		step := state.Steps[dep]
		if step == nil {
			return false, true
		}
		status := step.Status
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
	return e.loadState(runID)
}

func (e *Engine) loadState(runID string) (*model.RunState, error) {
	g, hash, aliases, err := e.loadGraph(runID)
	if err != nil {
		return nil, err
	}
	events, err := e.journal.Replay(runID)
	if err != nil {
		return nil, err
	}
	return project(runID, g, events, hash, aliases)
}

func (e *Engine) Events(runID string) ([]recovery.Event, error)  { return e.journal.Replay(runID) }
func (e *Engine) Bindings(runID string) ([]model.Binding, error) { return e.artifacts.List(runID) }
func (e *Engine) CompensationReceipts(runID string) ([]model.CompensationReceipt, error) {
	return e.compensator.List(runID)
}

// DefinitionTrace returns the immutable definition snapshots held by the run
// in revision order, so old contracts stay traceable after migrations.
func (e *Engine) DefinitionTrace(runID string) ([]model.Definition, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	base, err := e.journal.LoadDefinition(runID)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, err
	}
	var baseDef model.Definition
	if err := json.Unmarshal(base, &baseDef); err != nil {
		return nil, err
	}
	result := []model.Definition{baseDef}
	versions, err := e.journal.DefinitionVersions(runID)
	if err != nil {
		return nil, err
	}
	for _, version := range versions {
		b, err := e.journal.LoadDefinitionVersion(runID, version)
		if err != nil {
			return nil, err
		}
		var def model.Definition
		if err := json.Unmarshal(b, &def); err != nil {
			return nil, err
		}
		result = append(result, def)
	}
	return result, nil
}

// loadGraph loads the run's currently active definition together with the
// composed alias chain that translates original step ids onto it.
func (e *Engine) loadGraph(runID string) (*workflow.Graph, string, map[string]string, error) {
	base, err := e.journal.LoadDefinition(runID)
	if errors.Is(err, os.ErrNotExist) {
		return nil, "", nil, ErrRunNotFound
	}
	if err != nil {
		return nil, "", nil, err
	}
	events, replayErr := e.journal.Replay(runID)
	if replayErr != nil && !errors.Is(replayErr, recovery.ErrTruncatedTail) {
		return nil, "", nil, replayErr
	}
	activeBytes := base
	aliases := map[string]string{}
	expectedHash := ""
	var created createdData
	for _, event := range events {
		switch event.Type {
		case "run_created":
			_ = json.Unmarshal(event.Data, &created)
		case "definition_migrated":
			var data migrationData
			if err := json.Unmarshal(event.Data, &data); err != nil {
				return nil, "", nil, err
			}
			b, loadErr := e.journal.LoadDefinitionVersion(runID, data.DefinitionVersion)
			if loadErr != nil {
				return nil, "", nil, fmt.Errorf("migrated definition v%d snapshot is missing: %w", data.DefinitionVersion, loadErr)
			}
			activeBytes = b
			expectedHash = data.DefinitionHash
			aliases = workflow.ComposeAliasChain(aliases, data.Mapping)
		}
	}
	var def model.Definition
	if err := json.Unmarshal(activeBytes, &def); err != nil {
		return nil, "", nil, err
	}
	g, err := workflow.Build(def)
	if err != nil {
		return nil, "", nil, err
	}
	_, hash, err := workflow.Snapshot(def)
	if err != nil {
		return nil, "", nil, err
	}
	if len(events) > 0 && created.DefinitionHash != "" {
		recordedHash := created.DefinitionHash
		if expectedHash != "" {
			recordedHash = expectedHash
		}
		if recordedHash != hash {
			return nil, "", nil, ErrDefinitionDrift
		}
	}
	return g, hash, aliases, nil
}

func randomID(prefix string) (string, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s-%d-%s", prefix, time.Now().UTC().UnixMilli(), hex.EncodeToString(b)), nil
}
