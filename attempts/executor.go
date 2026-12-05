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

type Executor struct {
	store       *artifacts.Store
	receiptRoot string
	faults      FaultInjector
	mu          sync.Mutex
}

func NewExecutor(root string, store *artifacts.Store, faults FaultInjector) (*Executor, error) {
	if store == nil {
		return nil, errors.New("artifact store is required")
	}
	if faults == nil {
		faults = NoFaults{}
	}
	receipts := filepath.Join(root, "attempt-receipts")
	if err := os.MkdirAll(receipts, 0o755); err != nil {
		return nil, err
	}
	return &Executor{store: store, receiptRoot: receipts, faults: faults}, nil
}

func (e *Executor) Execute(ctx context.Context, runID string, step model.StepSpec, attemptID string) (model.Binding, error) {
	return e.ExecuteTenant(model.DefaultTenant, ctx, runID, step, attemptID)
}

// ExecuteTenant runs an attempt inside a tenant boundary. Every persisted
// receipt and produced binding carries the tenant, and all file effects resolve
// beneath that tenant's private resource namespace.
func (e *Executor) ExecuteTenant(tenant string, ctx context.Context, runID string, step model.StepSpec, attemptID string) (model.Binding, error) {
	tenant = model.NormalizeTenant(tenant)
	if err := model.ValidateTenant(tenant); err != nil {
		return model.Binding{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return model.Binding{}, err
	}
	if record, err := e.ProbeTenant(tenant, runID, attemptID); err == nil {
		if record.StepID != step.ID {
			return model.Binding{}, ErrAttemptConflict
		}
		if !model.SameTenant(record.TenantID, tenant) {
			return model.Binding{}, fmt.Errorf("%w: attempt %s belongs to another tenant", model.ErrCrossTenant, attemptID)
		}
		if record.Binding == nil {
			return model.Binding{}, errors.New(record.Error)
		}
		return *record.Binding, nil
	}
	started := time.Now().UTC()
	record := model.AttemptRecord{ID: attemptID, TenantID: tenant, RunID: runID, StepID: step.ID, Status: model.StepRunning, StartedAt: started}
	if err := e.faults.Check(runID, step.ID, BeforeEffect); err != nil {
		record.Status, record.Error, record.EndedAt = model.StepFailed, err.Error(), time.Now().UTC()
		_ = e.save(record)
		return model.Binding{}, err
	}
	binding, err := e.apply(tenant, step.Operation, runID, step.ID, attemptID)
	if err != nil {
		record.Status, record.Error, record.EndedAt = model.StepFailed, err.Error(), time.Now().UTC()
		_ = e.save(record)
		return model.Binding{}, err
	}
	record.Status, record.Binding, record.EndedAt = model.StepSucceeded, &binding, time.Now().UTC()
	if err := e.save(record); err != nil {
		return model.Binding{}, err
	}
	if err := e.store.Register(binding); err != nil {
		return model.Binding{}, err
	}
	if err := e.faults.Check(runID, step.ID, AfterEffect); err != nil {
		return binding, err
	}
	return binding, nil
}

func (e *Executor) Probe(runID, attemptID string) (model.AttemptRecord, error) {
	return e.ProbeTenant(model.DefaultTenant, runID, attemptID)
}

func (e *Executor) ProbeTenant(tenant, runID, attemptID string) (model.AttemptRecord, error) {
	b, err := os.ReadFile(e.receiptPathFor(tenant, runID, attemptID))
	if err != nil {
		return model.AttemptRecord{}, err
	}
	var record model.AttemptRecord
	if err := json.Unmarshal(b, &record); err != nil {
		return model.AttemptRecord{}, err
	}
	return record, nil
}

func (e *Executor) apply(tenant string, op model.Operation, runID, stepID, attemptID string) (model.Binding, error) {
	now := time.Now().UTC()
	tenant = model.NormalizeTenant(tenant)
	switch op.Kind {
	case "write_file":
		abs, err := e.store.ResolveFor(tenant, op.Path)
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
		return model.Binding{TenantID: tenant, RunID: runID, StepID: stepID, AttemptID: attemptID, Path: op.Path, Digest: digest, Size: size, Mode: model.CompensateDelete, CreatedAt: now}, nil
	case "append_file":
		abs, err := e.store.ResolveFor(tenant, op.Path)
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
		return model.Binding{TenantID: tenant, RunID: runID, StepID: stepID, AttemptID: attemptID, Path: op.Path, Digest: digest, Size: size, OriginalSize: originalSize, OriginalHash: originalHash, Mode: model.CompensateTruncate, CreatedAt: now}, nil
	case "synthesize":
		sum := sha256.Sum256([]byte(op.Content))
		return model.Binding{TenantID: tenant, RunID: runID, StepID: stepID, AttemptID: attemptID, Path: "synthetic://" + stepID, Digest: hex.EncodeToString(sum[:]), Size: int64(len(op.Content)), Mode: model.CompensateSemantic, CreatedAt: now}, nil
	default:
		return model.Binding{}, fmt.Errorf("unsupported operation %q", op.Kind)
	}
}

func (e *Executor) save(record model.AttemptRecord) error {
	b, err := json.MarshalIndent(record, "", "  ")
	if err != nil {
		return err
	}
	path := e.receiptPathFor(record.TenantID, record.RunID, record.ID)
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
	return e.receiptPathFor(model.DefaultTenant, runID, attemptID)
}

func (e *Executor) receiptPathFor(tenant, runID, attemptID string) string {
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
	t := model.NormalizeTenant(tenant)
	if t == model.DefaultTenant {
		return filepath.Join(e.receiptRoot, clean(runID), clean(attemptID)+".json")
	}
	return filepath.Join(e.receiptRoot, "tenants", clean(t), clean(runID), clean(attemptID)+".json")
}
