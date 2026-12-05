package recovery

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

var (
	ErrCorruptJournal = errors.New("journal checksum or sequence is invalid")
	ErrTruncatedTail  = errors.New("journal has a truncated final record")
	ErrLeaseHeld      = errors.New("run lease is held by another owner")
	ErrLeaseFenced    = errors.New("stale lease fence: a newer generation owns the run")
	ErrLeaseExpired   = errors.New("lease fence has expired")
	ErrLeaseReleased  = errors.New("lease fence was released")
	ErrEventFenced    = errors.New("journal event uses a stale fence generation")
)

type Event struct {
	Seq        uint64          `json:"seq"`
	RunID      string          `json:"run_id"`
	Type       string          `json:"type"`
	StepID     string          `json:"step_id,omitempty"`
	AttemptID  string          `json:"attempt_id,omitempty"`
	Generation uint64          `json:"generation,omitempty"`
	LeaseOwner string          `json:"lease_owner,omitempty"`
	At         time.Time       `json:"at"`
	Data       json.RawMessage `json:"data,omitempty"`
	PrevHash   string          `json:"prev_hash,omitempty"`
	Hash       string          `json:"hash"`
}

type Journal struct {
	root   string
	mu     sync.Mutex
	leases *LeaseStore
}

func NewJournal(root string) (*Journal, error) {
	if root == "" {
		return nil, errors.New("journal root is required")
	}
	if err := os.MkdirAll(filepath.Join(root, "runs"), 0o755); err != nil {
		return nil, err
	}
	return &Journal{root: root, leases: NewLeaseStore(root)}, nil
}

// BindLeaseStore lets the journal validate fence tokens against a shared
// lease store. Without it, events are still ordered and hash-chained but
// cannot be checked against live lease ownership.
func (j *Journal) BindLeaseStore(leases *LeaseStore) {
	j.leases = leases
}

func (j *Journal) Root() string               { return j.root }
func (j *Journal) RunDir(runID string) string { return filepath.Join(j.root, "runs", safeName(runID)) }
func (j *Journal) EventPath(runID string) string {
	return filepath.Join(j.RunDir(runID), "events.jsonl")
}

func (j *Journal) SaveDefinition(runID string, snapshot []byte) error {
	dir := j.RunDir(runID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	path := filepath.Join(dir, "definition.json")
	return writeAtomic(path, snapshot, 0o644)
}

func (j *Journal) LoadDefinition(runID string) ([]byte, error) {
	return os.ReadFile(filepath.Join(j.RunDir(runID), "definition.json"))
}

// Append writes one hash-chained event under the given fence. A zero fence is
// only valid for the pre-lease run_created event. Every later event must
// present the current lease generation: the live lease is validated and the
// generation must not regress relative to events already persisted. This is
// the durable guarantee that a superseded holder cannot keep writing
// terminal state even if it ignores the live lease check.
func (j *Journal) Append(runID, typ, stepID, attemptID string, data any, fence Fence) (Event, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if strings.TrimSpace(runID) == "" || strings.TrimSpace(typ) == "" {
		return Event{}, errors.New("run id and event type are required")
	}
	if fence.Generation == 0 {
		if typ != "run_created" {
			return Event{}, fmt.Errorf("%w: event %q requires a lease fence", ErrEventFenced, typ)
		}
	} else {
		if j.leases == nil {
			return Event{}, errors.New("journal cannot validate lease fence without a lease store")
		}
		if err := j.leases.Validate(runID, fence); err != nil {
			return Event{}, err
		}
	}
	dir := j.RunDir(runID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return Event{}, err
	}
	events, err := j.replayUnlocked(runID, true)
	if err != nil && !errors.Is(err, ErrTruncatedTail) {
		return Event{}, err
	}
	var maxGeneration uint64
	for _, prior := range events {
		if prior.Generation > maxGeneration {
			maxGeneration = prior.Generation
		}
	}
	if fence.Generation != 0 && fence.Generation < maxGeneration {
		return Event{}, fmt.Errorf("%w: generation=%d observed=%d", ErrEventFenced, fence.Generation, maxGeneration)
	}
	var prev string
	if len(events) > 0 {
		prev = events[len(events)-1].Hash
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return Event{}, err
	}
	e := Event{Seq: uint64(len(events) + 1), RunID: runID, Type: typ, StepID: stepID, AttemptID: attemptID, Generation: fence.Generation, LeaseOwner: fence.Owner, At: time.Now().UTC(), Data: raw, PrevHash: prev}
	e.Hash = hashEvent(e)
	line, err := json.Marshal(e)
	if err != nil {
		return Event{}, err
	}
	f, err := os.OpenFile(j.EventPath(runID), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return Event{}, err
	}
	if _, err = f.Write(append(line, '\n')); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return Event{}, err
	}
	if closeErr != nil {
		return Event{}, closeErr
	}
	return e, nil
}

// VerifyFences replays a run and proves every post-creation event carries a
// non-zero, monotonically non-decreasing fence generation attributed to a
// named owner. It is the offline audit counterpart to the live Append gate.
func (j *Journal) VerifyFences(runID string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	events, err := j.replayUnlocked(runID, false)
	if err != nil {
		return err
	}
	var maxGeneration uint64
	for _, e := range events {
		if e.Type == "run_created" {
			if e.Generation != 0 {
				return fmt.Errorf("%w: run_created must not carry a fence (record %d)", ErrEventFenced, e.Seq)
			}
			continue
		}
		if e.Generation == 0 {
			return fmt.Errorf("%w: event %q at record %d has no fence generation", ErrEventFenced, e.Type, e.Seq)
		}
		if e.LeaseOwner == "" {
			return fmt.Errorf("%w: event %q at record %d has no lease owner", ErrEventFenced, e.Type, e.Seq)
		}
		if e.Generation < maxGeneration {
			return fmt.Errorf("%w: event %q at record %d regresses to generation %d (observed %d)", ErrEventFenced, e.Type, e.Seq, e.Generation, maxGeneration)
		}
		maxGeneration = e.Generation
	}
	return nil
}

func (j *Journal) Replay(runID string) ([]Event, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.replayUnlocked(runID, false)
}

func (j *Journal) replayUnlocked(runID string, allowTail bool) ([]Event, error) {
	f, err := os.Open(j.EventPath(runID))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := bufio.NewReader(f)
	result := make([]Event, 0)
	var prev string
	for {
		line, readErr := r.ReadBytes('\n')
		if len(line) == 0 && readErr == io.EOF {
			break
		}
		complete := len(line) > 0 && line[len(line)-1] == '\n'
		line = []byte(strings.TrimSpace(string(line)))
		if len(line) == 0 && readErr == io.EOF {
			break
		}
		var e Event
		if err := json.Unmarshal(line, &e); err != nil || !complete {
			if readErr == io.EOF {
				if allowTail {
					return result, ErrTruncatedTail
				}
				return result, ErrTruncatedTail
			}
			return nil, fmt.Errorf("%w at record %d", ErrCorruptJournal, len(result)+1)
		}
		if e.Seq != uint64(len(result)+1) || e.RunID != runID || e.PrevHash != prev || e.Hash != hashEvent(e) {
			return nil, fmt.Errorf("%w at record %d", ErrCorruptJournal, len(result)+1)
		}
		result = append(result, e)
		prev = e.Hash
		if readErr == io.EOF {
			break
		}
	}
	return result, nil
}

func hashEvent(e Event) string {
	clone := e
	clone.Hash = ""
	b, _ := json.Marshal(clone)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func safeName(v string) string {
	if v == "" {
		return "_"
	}
	var b strings.Builder
	for _, r := range v {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func writeAtomic(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".opgraph-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	if err = tmp.Chmod(mode); err == nil {
		_, err = tmp.Write(data)
	}
	if err == nil {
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
