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
	events, validBytes, err := j.replayUnlockedDetailed(runID)
	if err != nil {
		if !errors.Is(err, ErrTruncatedTail) {
			return Event{}, err
		}
		// A crash mid-append left a partial final record. Drop the torn bytes
		// so the new record is written at the chain prefix boundary instead of
		// being concatenated onto the fragment. The torn record never validated
		// and therefore never represented a committed event.
		if truncErr := os.Truncate(j.EventPath(runID), validBytes); truncErr != nil {
			return Event{}, truncErr
		}
		events, _, err = j.replayUnlockedDetailed(runID)
		if err != nil {
			return Event{}, err
		}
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
	events, _, err := j.replayUnlockedDetailed(runID)
	return events, err
}

// RepairTruncatedTail removes a partial final journal record left by a crash
// during append. The valid hash-chained prefix is preserved verbatim. It
// returns repaired=true when a torn tail was removed. A half-written boundary
// marker is thus treated as absent (the boundary is not yet effective) rather
// than as a committed marker or an interior chain corruption.
func (j *Journal) RepairTruncatedTail(runID string) (bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	_, validBytes, err := j.replayUnlockedDetailed(runID)
	if err == nil {
		return false, nil
	}
	if !errors.Is(err, ErrTruncatedTail) {
		return false, err
	}
	if err := os.Truncate(j.EventPath(runID), validBytes); err != nil {
		return false, err
	}
	return true, nil
}

// replayUnlockedDetailed replays the chain and returns validBytes, the byte
// offset immediately after the last fully validated newline-terminated record.
// A final incomplete record yields ErrTruncatedTail together with the valid
// prefix events and that prefix's byte length.
func (j *Journal) replayUnlockedDetailed(runID string) ([]Event, int64, error) {
	f, err := os.Open(j.EventPath(runID))
	if errors.Is(err, os.ErrNotExist) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()
	r := bufio.NewReader(f)
	result := make([]Event, 0)
	var prev string
	var validBytes int64
	for {
		line, readErr := r.ReadBytes('\n')
		rawLen := int64(len(line))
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
				// A final record without its newline (or with unparseable
				// JSON at EOF) is a torn tail, never interior corruption.
				return result, validBytes, ErrTruncatedTail
			}
			return nil, validBytes, fmt.Errorf("%w at record %d", ErrCorruptJournal, len(result)+1)
		}
		if e.Seq != uint64(len(result)+1) || e.RunID != runID || e.PrevHash != prev || e.Hash != hashEvent(e) {
			return nil, validBytes, fmt.Errorf("%w at record %d", ErrCorruptJournal, len(result)+1)
		}
		result = append(result, e)
		prev = e.Hash
		validBytes += rawLen
		if readErr == io.EOF {
			break
		}
	}
	return result, validBytes, nil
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
