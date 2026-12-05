package attempts

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"opgraph/artifacts"
	"opgraph/model"
	"opgraph/recovery"
)

var (
	ErrInjectedBeforeEffect = errors.New("injected failure before effect")
	ErrInjectedAfterEffect  = errors.New("injected failure after effect before scheduler acknowledgement")
	ErrAttemptConflict      = errors.New("attempt identity reused for a different step")
)

type FaultPoint string

const (
	BeforeEffect FaultPoint = "before_effect"
	AfterEffect  FaultPoint = "after_effect"
)

type FaultInjector interface {
	Check(runID, stepID string, point FaultPoint) error
}

type NoFaults struct{}

func (NoFaults) Check(string, string, FaultPoint) error { return nil }

type ScriptedFaults struct {
	mu        sync.Mutex
	remaining map[string]int
}

func NewScriptedFaults(plan map[string]int) *ScriptedFaults {
	copyPlan := map[string]int{}
	for k, v := range plan {
		copyPlan[k] = v
	}
	return &ScriptedFaults{remaining: copyPlan}
}

func (s *ScriptedFaults) Check(runID, stepID string, point FaultPoint) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := runID + "/" + stepID + "/" + string(point)
	if s.remaining[key] <= 0 {
		return nil
	}
	s.remaining[key]--
	if point == BeforeEffect {
		return ErrInjectedBeforeEffect
	}
	return ErrInjectedAfterEffect
}

// Fence is re-exported so callers do not need a second import just to pass a
// fencing token to the executor.
type Fence = recovery.Fence

// FenceValidator validates that a fence still names the current lease holder.
// *recovery.LeaseStore satisfies it.
type FenceValidator interface {
	Validate(runID string, fence Fence) error
}

type Executor struct {
	store       *artifacts.Store
	receiptRoot string
	faults      FaultInjector
	fences      FenceValidator
	mu          sync.Mutex
}

func NewExecutor(root string, store *artifacts.Store, faults FaultInjector, fences FenceValidator) (*Executor, error) {
	if store == nil {
		return nil, errors.New("artifact store is required")
	}
	if faults == nil {
		faults = NoFaults{}
	}
	if fences == nil {
		return nil, errors.New("lease fence validator is required")
	}
	receipts := filepath.Join(root, "attempt-receipts")
	if err := os.MkdirAll(receipts, 0o755); err != nil {
		return nil, err
	}
	return &Executor{store: store, receiptRoot: receipts, faults: faults, fences: fences}, nil
}

// Execute performs the operation only while the fence names the current lease
// holder. The gate runs on open, on the recovered-attempt probe path and again
// immediately before the external effect, so a lease lost mid-attempt cannot
// produce an effect attributed to a stale generation. The returned binding is
// stamped with the fence that authorized it.
func (e *Executor) Execute(ctx context.Context, runID string, step model.StepSpec, attemptID string, fence Fence) (model.Binding, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.checkFence(runID, fence); err != nil {
		return model.Binding{}, err
	}
	if err := ctx.Err(); err != nil {
		return model.Binding{}, err
	}
	if record, err := e.Probe(runID, attemptID, fence); err == nil {
		if record.StepID != step.ID {
			return model.Binding{}, ErrAttemptConflict
		}
		if record.Binding == nil {
			return model.Binding{}, errors.New(record.Error)
		}
		return *record.Binding, nil
	}
	started := time.Now().UTC()
	record := model.AttemptRecord{ID: attemptID, RunID: runID, StepID: step.ID, Status: model.StepRunning, LeaseGeneration: fence.Generation, LeaseOwner: fence.Owner, StartedAt: started}
	if err := e.faults.Check(runID, step.ID, BeforeEffect); err != nil {
		record.Status, record.Error, record.EndedAt = model.StepFailed, err.Error(), time.Now().UTC()
		_ = e.save(record)
		return model.Binding{}, err
	}
	// Re-check immediately before touching the external resource.
	if err := e.checkFence(runID, fence); err != nil {
		return model.Binding{}, err
	}
	binding, err := e.apply(step.Operation, runID, step.ID, attemptID)
	if err != nil {
		record.Status, record.Error, record.EndedAt = model.StepFailed, err.Error(), time.Now().UTC()
		_ = e.save(record)
		return model.Binding{}, err
	}
	binding.LeaseGeneration, binding.LeaseOwner = fence.Generation, fence.Owner
	record.Status, record.Binding, record.EndedAt = model.StepSucceeded, &binding, time.Now().UTC()
	if err := e.save(record); err != nil {
		return model.Binding{}, err
	}
	if err := e.store.Register(binding); err != nil {
		return model.Binding{}, err
	}
	// The effect is durable; validate once more before reporting success so a
	// generation superseded while the effect ran cannot be acknowledged.
	if err := e.checkFence(runID, fence); err != nil {
		return binding, err
	}
	if err := e.faults.Check(runID, step.ID, AfterEffect); err != nil {
		return binding, err
	}
	return binding, nil
}

func (e *Executor) checkFence(runID string, fence Fence) error {
	if fence.Generation == 0 || fence.Owner == "" {
		return errors.New("attempt requires a non-zero lease fence")
	}
	return e.fences.Validate(runID, fence)
}

// Probe reads a persisted attempt receipt, refusing stale fence holders so a
// superseded worker cannot reconcile or claim another generation's effect.
func (e *Executor) Probe(runID, attemptID string, fence Fence) (model.AttemptRecord, error) {
	if err := e.checkFence(runID, fence); err != nil {
		return model.AttemptRecord{}, err
	}
	b, err := os.ReadFile(e.receiptPath(runID, attemptID))
	if err != nil {
		return model.AttemptRecord{}, err
	}
	var record model.AttemptRecord
	if err := json.Unmarshal(b, &record); err != nil {
		return model.AttemptRecord{}, err
	}
	return record, nil
}

func (e *Executor) apply(op model.Operation, runID, stepID, attemptID string) (model.Binding, error) {
	now := time.Now().UTC()
	switch op.Kind {
	case "write_file":
		abs, err := e.store.Resolve(op.Path)
		if err != nil {
			return model.Binding{}, err
		}
		if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
			return model.Binding{}, err
		}
		f, err := os.OpenFile(abs, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err != nil {
			return model.Binding{}, err
		}
		_, writeErr := f.WriteString(op.Content)
		if writeErr == nil {
			writeErr = f.Sync()
		}
		closeErr := f.Close()
		if writeErr != nil {
			return model.Binding{}, writeErr
		}
		if closeErr != nil {
			return model.Binding{}, closeErr
		}
		digest, size, err := artifacts.DigestFile(abs)
		if err != nil {
			return model.Binding{}, err
		}
		return model.Binding{RunID: runID, StepID: stepID, AttemptID: attemptID, Path: op.Path, Digest: digest, Size: size, Mode: model.CompensateDelete, CreatedAt: now}, nil
	case "append_file":
		abs, err := e.store.Resolve(op.Path)
		if err != nil {
			return model.Binding{}, err
		}
		if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
			return model.Binding{}, err
		}
		var originalSize int64
		var originalHash string
		if _, statErr := os.Stat(abs); statErr == nil {
			originalHash, originalSize, err = artifacts.DigestFile(abs)
			if err != nil {
				return model.Binding{}, err
			}
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return model.Binding{}, statErr
		}
		f, err := os.OpenFile(abs, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return model.Binding{}, err
		}
		_, writeErr := f.WriteString(op.Content)
		if writeErr == nil {
			writeErr = f.Sync()
		}
		closeErr := f.Close()
		if writeErr != nil {
			return model.Binding{}, writeErr
		}
		if closeErr != nil {
			return model.Binding{}, closeErr
		}
		digest, size, err := artifacts.DigestFile(abs)
		if err != nil {
			return model.Binding{}, err
		}
		return model.Binding{RunID: runID, StepID: stepID, AttemptID: attemptID, Path: op.Path, Digest: digest, Size: size, OriginalSize: originalSize, OriginalHash: originalHash, Mode: model.CompensateTruncate, CreatedAt: now}, nil
	case "synthesize":
		sum := sha256.Sum256([]byte(op.Content))
		return model.Binding{RunID: runID, StepID: stepID, AttemptID: attemptID, Path: "synthetic://" + stepID, Digest: hex.EncodeToString(sum[:]), Size: int64(len(op.Content)), Mode: model.CompensateSemantic, CreatedAt: now}, nil
	default:
		return model.Binding{}, fmt.Errorf("unsupported operation %q", op.Kind)
	}
}

func (e *Executor) save(record model.AttemptRecord) error {
	b, err := json.MarshalIndent(record, "", "  ")
	if err != nil {
		return err
	}
	path := e.receiptPath(record.RunID, record.ID)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".attempt-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	if _, err = tmp.Write(b); err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(name, path)
}

func (e *Executor) receiptPath(runID, attemptID string) string {
	clean := func(v string) string {
		var b strings.Builder
		for _, r := range v {
			if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' {
				b.WriteRune(r)
			} else {
				b.WriteByte('_')
			}
		}
		return b.String()
	}
	return filepath.Join(e.receiptRoot, clean(runID), clean(attemptID)+".json")
}
