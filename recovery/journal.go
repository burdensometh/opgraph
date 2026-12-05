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

	"opgraph/model"
)

var (
	ErrCorruptJournal = errors.New("journal checksum or sequence is invalid")
	ErrTruncatedTail  = errors.New("journal has a truncated final record")
	ErrLeaseHeld      = errors.New("run lease is held by another owner")
)

type Event struct {
	Seq       uint64          `json:"seq"`
	TenantID  string          `json:"tenant_id,omitempty"`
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

func (j *Journal) Root() string { return j.root }

// runDirFor resolves the durable directory of a run inside a tenant boundary.
// The default/empty tenant keeps the historical layout state/runs/<run> so
// existing data and callers remain compatible; every named tenant gets its
// own subtree state/tenants/<tenant>/runs/<run>.
func runDirFor(root, tenant, runID string) string {
	t := model.NormalizeTenant(tenant)
	if t == model.DefaultTenant {
		return filepath.Join(root, "runs", safeName(runID))
	}
	return filepath.Join(root, "tenants", safeName(t), "runs", safeName(runID))
}

func (j *Journal) RunDir(runID string) string { return j.RunDirFor("", runID) }

func (j *Journal) RunDirFor(tenant, runID string) string {
	return runDirFor(j.root, tenant, runID)
}

func (j *Journal) EventPath(runID string) string { return j.EventPathFor("", runID) }

func (j *Journal) EventPathFor(tenant, runID string) string {
	return filepath.Join(j.RunDirFor(tenant, runID), "events.jsonl")
}

func (j *Journal) SaveDefinition(runID string, snapshot []byte) error {
	return j.SaveDefinitionFor("", runID, snapshot)
}

func (j *Journal) SaveDefinitionFor(tenant, runID string, snapshot []byte) error {
	dir := j.RunDirFor(tenant, runID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	path := filepath.Join(dir, "definition.json")
	return writeAtomic(path, snapshot, 0o644)
}

func (j *Journal) LoadDefinition(runID string) ([]byte, error) {
	return j.LoadDefinitionFor("", runID)
}

func (j *Journal) LoadDefinitionFor(tenant, runID string) ([]byte, error) {
	return os.ReadFile(filepath.Join(j.RunDirFor(tenant, runID), "definition.json"))
}

func (j *Journal) Append(runID, typ, stepID, attemptID string, data any) (Event, error) {
	return j.AppendTenant("", runID, typ, stepID, attemptID, data)
}

// AppendTenant appends a hash-chained event inside the given tenant boundary.
// The tenant is recorded in the event and covered by the chain hash.
func (j *Journal) AppendTenant(tenant, runID, typ, stepID, attemptID string, data any) (Event, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if strings.TrimSpace(runID) == "" || strings.TrimSpace(typ) == "" {
		return Event{}, errors.New("run id and event type are required")
	}
	tenant = model.NormalizeTenant(tenant)
	if err := model.ValidateTenant(tenant); err != nil {
		return Event{}, err
	}
	dir := j.RunDirFor(tenant, runID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return Event{}, err
	}
	eventPath := j.EventPathFor(tenant, runID)
	events, err := j.replayPath(eventPath, runID, true)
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
	e := Event{Seq: uint64(len(events) + 1), TenantID: tenant, RunID: runID, Type: typ, StepID: stepID, AttemptID: attemptID, At: time.Now().UTC(), Data: raw, PrevHash: prev}
	e.Hash = hashEvent(e)
	line, err := json.Marshal(e)
	if err != nil {
		return Event{}, err
	}
	f, err := os.OpenFile(eventPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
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
	return j.ReplayTenant("", runID)
}

func (j *Journal) ReplayTenant(tenant, runID string) ([]Event, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.replayPath(j.EventPathFor(tenant, runID), runID, false)
}

func (j *Journal) replayPath(eventPath, runID string, _ bool) ([]Event, error) {
	f, err := os.Open(eventPath)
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
