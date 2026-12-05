package attempts

import (
	"bytes"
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
	// ErrAttemptClosed means the attempt terminally failed before producing any
	// effect. Its identity must not be reused; the scheduler starts a fresh
	// attempt and links both IDs in the journal.
	ErrAttemptClosed = errors.New("attempt terminated before its effect; a fresh attempt identity is required")
	// ErrEffectConflict means a dangling effect exists but the underlying
	// resource no longer matches what the attempt recorded. The step must stop
	// in an explainable manual-resolution state instead of repeating work.
	ErrEffectConflict = errors.New("dangling effect conflicts with the current resource state")
	// ErrReceiptCorrupt means the stable-identity receipt itself is unreadable
	// or internally inconsistent, so the effect cannot be adjudicated safely.
	ErrReceiptCorrupt = errors.New("attempt receipt is corrupt or unreadable")
)

// Recovery outcomes recorded on the journal's effect_reconciled events. They
// make the original-attempt to recovery-result mapping independently auditable.
const (
	OutcomeAdoptedCompleted = "adopted_completed_receipt"
	OutcomeAdoptedDangling  = "adopted_dangling_effect"
	OutcomeReexecuted       = "reexecuted_unapplied_attempt"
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

// ExecuteResult tells the scheduler whether the effect was physically applied
// in this call or taken over from a previous attempt of the same identity.
type ExecuteResult struct {
	Binding  model.Binding
	Reused   bool
	Outcome  string
	Reason   string
	RecordID string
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

// Execute applies the operation exactly once per stable attempt identity.
// On recovery it adjudicates the persisted receipt: a completed effect is
// verified and adopted, an intent-phase effect is either adopted, re-executed
// when it genuinely never landed, or parked in manual resolution when damaged
// or conflicting.
func (e *Executor) Execute(ctx context.Context, runID string, step model.StepSpec, attemptID string) (ExecuteResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return ExecuteResult{}, err
	}
	record, probeErr := e.Probe(runID, attemptID)
	if probeErr == nil {
		return e.adjudicate(ctx, step, record)
	}
	if !errors.Is(probeErr, os.ErrNotExist) {
		return ExecuteResult{}, fmt.Errorf("%w for attempt %s: %v", ErrReceiptCorrupt, attemptID, probeErr)
	}
	return e.startFresh(ctx, runID, step, attemptID)
}

// adjudicate classifies a persisted attempt and never silently replays an effect.
func (e *Executor) adjudicate(ctx context.Context, step model.StepSpec, record model.AttemptRecord) (ExecuteResult, error) {
	if err := ctx.Err(); err != nil {
		return ExecuteResult{}, err
	}
	if record.RunID == "" || record.ID == "" || record.StepID == "" {
		return ExecuteResult{}, fmt.Errorf("%w: receipt %s is missing identity fields", ErrReceiptCorrupt, record.ID)
	}
	if record.StepID != step.ID {
		return ExecuteResult{}, fmt.Errorf("%w: attempt %s belongs to step %s, requested by %s", ErrAttemptConflict, record.ID, record.StepID, step.ID)
	}
	switch record.Phase {
	case model.PhaseCompleted:
		return e.adoptCompleted(record)
	case model.PhaseFailed:
		// A terminal pre-effect failure produced no effect. The identity is
		// closed so the scheduler must replace it rather than replay under it.
		return ExecuteResult{}, fmt.Errorf("%w: attempt %s failed before its effect (%s)", ErrAttemptClosed, record.ID, record.Error)
	case model.PhaseIntent:
		return e.adjudicateIntent(step, record)
	default:
		return ExecuteResult{}, fmt.Errorf("%w: unknown attempt phase %q for %s", ErrReceiptCorrupt, record.Phase, record.ID)
	}
}

// adoptCompleted trusts the stable receipt only after the physical resource
// still matches the recorded digest; ownership registration is idempotent.
func (e *Executor) adoptCompleted(record model.AttemptRecord) (ExecuteResult, error) {
	if record.Binding == nil {
		return ExecuteResult{}, fmt.Errorf("%w: completed attempt %s has no binding", ErrReceiptCorrupt, record.ID)
	}
	binding := *record.Binding
	if _, _, err := e.store.VerifyCurrent(binding); err != nil {
		// Keep the original binding visible as evidence, then park the step.
		_ = e.store.Register(binding)
		return ExecuteResult{}, fmt.Errorf("%w: attempt %s resource %s failed verification: %v", ErrEffectConflict, record.ID, binding.Path, err)
	}
	if err := e.store.Register(binding); err != nil {
		return ExecuteResult{}, fmt.Errorf("%w: cannot re-register attempt %s: %v", ErrEffectConflict, record.ID, err)
	}
	return ExecuteResult{Binding: binding, Reused: true, Outcome: OutcomeAdoptedCompleted, Reason: "completed receipt verified against the current resource", RecordID: record.ID}, nil
}

// adjudicateIntent handles a crash window where the intent receipt landed but
// the completed receipt did not. The physical resource is the source of truth.
func (e *Executor) adjudicateIntent(step model.StepSpec, record model.AttemptRecord) (ExecuteResult, error) {
	switch step.Operation.Kind {
	case "write_file":
		return e.adjudicateWrite(step, record)
	case "append_file":
		return e.adjudicateAppend(step, record)
	case "synthesize":
		// Pure deterministic computation: re-deriving the binding produces the
		// identical effect, so it can always be adopted under the same identity.
		binding, err := e.apply(step.Operation, record.RunID, record.StepID, record.ID)
		if err != nil {
			return ExecuteResult{}, err
		}
		return e.publishAdoption(record, binding, OutcomeAdoptedDangling, "synthetic effect is deterministic and re-derives identically")
	default:
		return ExecuteResult{}, fmt.Errorf("unsupported operation %q", step.Operation.Kind)
	}
}

func (e *Executor) adjudicateWrite(step model.StepSpec, record model.AttemptRecord) (ExecuteResult, error) {
	abs, err := e.store.Resolve(step.Operation.Path)
	if err != nil {
		return ExecuteResult{}, err
	}
	digest, size, statErr := artifacts.DigestFile(abs)
	if errors.Is(statErr, os.ErrNotExist) {
		// The effect genuinely never landed: re-execute under the same identity.
		return e.runEffectAndComplete(record, step, OutcomeReexecuted, "no resource present; the intent-phase attempt never applied")
	}
	if statErr != nil {
		return ExecuteResult{}, statErr
	}
	want := sha256.Sum256([]byte(step.Operation.Content))
	wantDigest := hex.EncodeToString(want[:])
	if digest == wantDigest && size == int64(len(step.Operation.Content)) {
		binding := model.Binding{RunID: record.RunID, StepID: record.StepID, AttemptID: record.ID, Path: step.Operation.Path, Digest: digest, Size: size, Mode: model.CompensateDelete, CreatedAt: record.StartedAt}
		return e.publishAdoption(record, binding, OutcomeAdoptedDangling, "file already contains exactly this attempt's content")
	}
	return ExecuteResult{}, fmt.Errorf("%w: attempt %s intended %s with digest %s but found digest %s (size %d)", ErrEffectConflict, record.ID, step.Operation.Path, wantDigest, digest, size)
}

func (e *Executor) adjudicateAppend(step model.StepSpec, record model.AttemptRecord) (ExecuteResult, error) {
	if record.PreSnapshot == nil {
		return ExecuteResult{}, fmt.Errorf("%w: append attempt %s lost its pre-append snapshot", ErrReceiptCorrupt, record.ID)
	}
	pre := record.PreSnapshot
	abs, err := e.store.Resolve(step.Operation.Path)
	if err != nil {
		return ExecuteResult{}, err
	}
	current, readErr := os.ReadFile(abs)
	if errors.Is(readErr, os.ErrNotExist) {
		if pre.Existed {
			return ExecuteResult{}, fmt.Errorf("%w: append attempt %s lost a resource that existed before the attempt", ErrEffectConflict, record.ID)
		}
		return e.runEffectAndComplete(record, step, OutcomeReexecuted, "no resource present; the intent-phase append never applied")
	}
	if readErr != nil {
		return ExecuteResult{}, readErr
	}
	// Verify the pre-attempt prefix is untouched: a foreign modification here
	// means the resource is no longer solely explainable by this attempt.
	if pre.Existed {
		if int64(len(current)) < pre.Size {
			return ExecuteResult{}, fmt.Errorf("%w: append attempt %s resource shrank below its pre-attempt size", ErrEffectConflict, record.ID)
		}
		prefixDigest := digestBytes(current[:pre.Size])
		if prefixDigest != pre.Hash {
			return ExecuteResult{}, fmt.Errorf("%w: append attempt %s pre-attempt content was modified by another writer", ErrEffectConflict, record.ID)
		}
	}
	fragment := []byte(step.Operation.Content)
	offset := pre.Size
	if int64(len(current)) >= offset+int64(len(fragment)) && bytes.Equal(current[offset:offset+int64(len(fragment))], fragment) {
		tail := current[offset+int64(len(fragment)):]
		if len(tail) > 0 {
			return ExecuteResult{}, fmt.Errorf("%w: append attempt %s fragment is present but a later writer appended %d extra bytes", ErrEffectConflict, record.ID, len(tail))
		}
		binding := model.Binding{RunID: record.RunID, StepID: record.StepID, AttemptID: record.ID, Path: step.Operation.Path, Digest: digestBytes(current), Size: int64(len(current)), OriginalSize: pre.Size, OriginalHash: pre.Hash, Mode: model.CompensateTruncate, CreatedAt: record.StartedAt}
		return e.publishAdoption(record, binding, OutcomeAdoptedDangling, "append fragment found exactly at the recorded offset with no later writer")
	}
	// The fragment is absent. If nothing was appended beyond the pre-snapshot
	// state, the effect truly never landed and may be re-executed safely.
	if int64(len(current)) == offset {
		return e.runEffectAndComplete(record, step, OutcomeReexecuted, "resource was unchanged after the intent record; the append never applied")
	}
	return ExecuteResult{}, fmt.Errorf("%w: append attempt %s has partial or foreign bytes at offset %d", ErrEffectConflict, record.ID, offset)
}

// startFresh persists the intent receipt before touching any resource, which is
// what makes a later crash recoverable by the stable attempt identity.
func (e *Executor) startFresh(ctx context.Context, runID string, step model.StepSpec, attemptID string) (ExecuteResult, error) {
	record := model.AttemptRecord{ID: attemptID, RunID: runID, StepID: step.ID, Phase: model.PhaseIntent, Status: model.StepRunning, OpKind: step.Operation.Kind, OpPath: step.Operation.Path, Fingerprint: fingerprint(step.Operation), StartedAt: time.Now().UTC()}
	if step.Operation.Kind == "append_file" {
		snapshot, err := e.preSnapshot(step.Operation.Path)
		if err != nil {
			return ExecuteResult{}, err
		}
		record.PreSnapshot = snapshot
	}
	if err := e.save(record); err != nil {
		return ExecuteResult{}, err
	}
	if err := e.faults.Check(runID, step.ID, BeforeEffect); err != nil {
		record.Phase, record.Status, record.Error, record.EndedAt = model.PhaseFailed, model.StepFailed, err.Error(), time.Now().UTC()
		_ = e.save(record)
		return ExecuteResult{}, err
	}
	return e.runEffectAndComplete(record, step, "", "")
}

// runEffectAndComplete physically applies the effect and upgrades the same
// stable receipt from intent to completed.
func (e *Executor) runEffectAndComplete(record model.AttemptRecord, step model.StepSpec, outcome, reason string) (ExecuteResult, error) {
	binding, err := e.apply(step.Operation, record.RunID, record.StepID, record.ID)
	if err != nil {
		record.Phase, record.Status, record.Error, record.EndedAt = model.PhaseFailed, model.StepFailed, err.Error(), time.Now().UTC()
		_ = e.save(record)
		return ExecuteResult{}, err
	}
	result, err := e.publishAdoption(record, binding, outcome, reason)
	if err != nil {
		return ExecuteResult{}, err
	}
	if err := e.faults.Check(record.RunID, record.StepID, AfterEffect); err != nil {
		return result, err
	}
	return result, nil
}

// publishAdoption writes the completed receipt and idempotently registers the
// ownership binding. An empty outcome denotes a first-time application.
func (e *Executor) publishAdoption(record model.AttemptRecord, binding model.Binding, outcome, reason string) (ExecuteResult, error) {
	record.Phase, record.Status, record.Binding, record.EndedAt = model.PhaseCompleted, model.StepSucceeded, &binding, time.Now().UTC()
	if err := e.save(record); err != nil {
		return ExecuteResult{}, err
	}
	if err := e.store.Register(binding); err != nil {
		return ExecuteResult{}, err
	}
	if outcome == "" {
		outcome = "applied"
		reason = "effect applied under a fresh attempt identity"
	}
	reused := outcome == OutcomeAdoptedCompleted || outcome == OutcomeAdoptedDangling
	return ExecuteResult{Binding: binding, Reused: reused, Outcome: outcome, Reason: reason, RecordID: record.ID}, nil
}

func (e *Executor) preSnapshot(relPath string) (*model.AttemptPreSnapshot, error) {
	abs, err := e.store.Resolve(relPath)
	if err != nil {
		return nil, err
	}
	b, readErr := os.ReadFile(abs)
	if errors.Is(readErr, os.ErrNotExist) {
		return &model.AttemptPreSnapshot{Existed: false}, nil
	}
	if readErr != nil {
		return nil, readErr
	}
	return &model.AttemptPreSnapshot{Existed: true, Size: int64(len(b)), Hash: digestBytes(b)}, nil
}

func (e *Executor) Probe(runID, attemptID string) (model.AttemptRecord, error) {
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

// SaveReceipt persists an attempt record under its stable identity. Recovery
// tooling uses it to reconstruct intent/failed receipts when seeding a run.
func (e *Executor) SaveReceipt(record model.AttemptRecord) error {
	return e.save(record)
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

func fingerprint(op model.Operation) string {
	h := sha256.New()
	h.Write([]byte(op.Kind))
	h.Write([]byte{0})
	h.Write([]byte(op.Path))
	h.Write([]byte{0})
	h.Write([]byte(op.Content))
	return hex.EncodeToString(h.Sum(nil))
}

// Fingerprint exposes the deterministic operation fingerprint so recovery
// tooling and tests can construct intent receipts outside the executor.
func Fingerprint(op model.Operation) string { return fingerprint(op) }

func digestBytes(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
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
