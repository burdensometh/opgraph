package recovery

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// RepairTruncatedTail removes a torn (newline-less) final record from the run
// journal. Complete, chain-valid records are never touched. It is a no-op when
// the file is absent or ends with a complete line. The number of bytes removed
// is returned (zero when nothing was repaired).
func (j *Journal) RepairTruncatedTail(runID string) (int64, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.repairTailUnlocked(runID)
}

// repairTailUnlocked is the lock-free implementation shared by Append and the
// migration resumer. Callers must hold j.mu.
func (j *Journal) repairTailUnlocked(runID string) (int64, error) {
	path := j.EventPath(runID)
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	size := info.Size()

	r := bufio.NewReader(f)
	var consumed int64
	var lastLineStart int64
	for {
		line, readErr := r.ReadBytes('\n')
		if len(line) == 0 {
			break
		}
		lastLineStart = consumed
		consumed += int64(len(line))
		if readErr == io.EOF {
			if line[len(line)-1] != '\n' {
				// The final write never reached its newline: it is not a fact.
				if err := f.Truncate(lastLineStart); err != nil {
					return 0, err
				}
				if err := f.Sync(); err != nil {
					return 0, err
				}
				return size - lastLineStart, nil
			}
			break
		}
		if readErr != nil {
			return 0, readErr
		}
	}
	return 0, nil
}

// AppendReconstructed appends events rebuilt from an external (legacy) source.
// Unlike Append, callers may supply the historical At timestamp and migration
// provenance; Seq, PrevHash and Hash are always assigned by the journal so the
// resulting chain is indistinguishable in integrity from native v2 writes.
// Each event is fsynced individually, so an interruption leaves a complete
// prefix that a re-run can resume from. The stored events (with assigned
// sequence and hashes) are returned.
func (j *Journal) AppendReconstructed(runID string, events []Event) ([]Event, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if len(events) == 0 {
		return nil, nil
	}
	existing, err := j.replayUnlocked(runID, true)
	if err != nil {
		if errors.Is(err, ErrTruncatedTail) {
			if _, rerr := j.repairTailUnlocked(runID); rerr != nil {
				return nil, rerr
			}
			existing, err = j.replayUnlocked(runID, true)
			if err != nil {
				return nil, err
			}
		} else {
			return nil, err
		}
	}
	dir := j.RunDir(runID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	var prev string
	if len(existing) > 0 {
		prev = existing[len(existing)-1].Hash
	}
	stored := make([]Event, 0, len(events))
	for i, e := range events {
		e.Seq = uint64(len(existing) + i + 1)
		e.RunID = runID
		e.PrevHash = prev
		e.Hash = hashEvent(e)
		line, err := json.Marshal(e)
		if err != nil {
			return nil, err
		}
		f, err := os.OpenFile(j.EventPath(runID), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return nil, err
		}
		if _, err := f.Write(append(line, '\n')); err == nil {
			err = f.Sync()
		}
		closeErr := f.Close()
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}
		prev = e.Hash
		stored = append(stored, e)
	}
	return stored, nil
}

// WriteRunFile atomically writes a named auxiliary file inside the run's state
// directory (for example the v1 migration checkpoint). It never touches
// events.jsonl or definition.json.
func (j *Journal) WriteRunFile(runID, name string, data []byte) error {
	if name == "" || stringsContainsSlash(name) {
		return fmt.Errorf("invalid run file name %q", name)
	}
	dir := j.RunDir(runID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	return writeAtomic(filepath.Join(dir, name), data, 0o644)
}

func stringsContainsSlash(s string) bool {
	for _, r := range s {
		if r == '/' || r == '\\' {
			return true
		}
	}
	return false
}
