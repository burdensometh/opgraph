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
	"sort"
	"strings"
	"sync"
	"time"
)

var (
	ErrCorruptJournal = errors.New("journal checksum or sequence is invalid")
	ErrTruncatedTail  = errors.New("journal has a truncated final record")
	ErrLeaseHeld      = errors.New("run lease is held by another owner")
)

type Event struct {
	Seq       uint64          `json:"seq"`
	RunID     string          `json:"run_id"`
	Type      string          `json:"type"`
	StepID    string          `json:"step_id,omitempty"`
	AttemptID string          `json:"attempt_id,omitempty"`
	At        time.Time       `json:"at"`
	Data      json.RawMessage `json:"data,omitempty"`
	PrevHash  string          `json:"prev_hash,omitempty"`
	Hash      string          `json:"hash"`
}

type Journal struct {
	root string
	mu   sync.Mutex
}

func NewJournal(root string) (*Journal, error) {
	if root == "" {
		return nil, errors.New("journal root is required")
	}
	if err := os.MkdirAll(filepath.Join(root, "runs"), 0o755); err != nil {
		return nil, err
	}
	return &Journal{root: root}, nil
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

// SaveDefinitionVersion stores a migrated revision alongside the immutable
// baseline snapshot. The baseline definition.json is never overwritten, so the
// original contract stays traceable for the whole life of the run.
func (j *Journal) SaveDefinitionVersion(runID string, version int, snapshot []byte) error {
	if version <= 0 {
		return errors.New("definition version must be positive")
	}
	dir := j.RunDir(runID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	return writeAtomic(filepath.Join(dir, fmt.Sprintf("definition.v%d.json", version)), snapshot, 0o644)
}

func (j *Journal) LoadDefinitionVersion(runID string, version int) ([]byte, error) {
	return os.ReadFile(filepath.Join(j.RunDir(runID), fmt.Sprintf("definition.v%d.json", version)))
}

// DefinitionVersions lists every revision snapshot held by this run, smallest
// version first.
func (j *Journal) DefinitionVersions(runID string) ([]int, error) {
	entries, err := os.ReadDir(j.RunDir(runID))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	versions := make([]int, 0)
	for _, entry := range entries {
		name := entry.Name()
		if name == "definition.json" {
			continue
		}
		var version int
		if _, err := fmt.Sscanf(name, "definition.v%d.json", &version); err == nil {
			versions = append(versions, version)
		}
	}
	sort.Ints(versions)
	return versions, nil
}

func (j *Journal) Append(runID, typ, stepID, attemptID string, data any) (Event, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if strings.TrimSpace(runID) == "" || strings.TrimSpace(typ) == "" {
		return Event{}, errors.New("run id and event type are required")
	}
	dir := j.RunDir(runID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return Event{}, err
	}
	events, err := j.replayUnlocked(runID, true)
	if err != nil && !errors.Is(err, ErrTruncatedTail) {
		return Event{}, err
	}
	var prev string
	if len(events) > 0 {
		prev = events[len(events)-1].Hash
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return Event{}, err
	}
	e := Event{Seq: uint64(len(events) + 1), RunID: runID, Type: typ, StepID: stepID, AttemptID: attemptID, At: time.Now().UTC(), Data: raw, PrevHash: prev}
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
