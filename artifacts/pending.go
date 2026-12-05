package artifacts

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"opgraph/model"
)

// PendingStatus marks a resource claim whose owner could not be proven. Such
// resources are never bound and never deleted by migration or compensation;
// they wait for an explicit human resolution.
const PendingStatusPending = "pending_ownership"

// Pending reason codes. They describe why attribution proof failed so an
// operator can act on the queue without guessing.
const (
	PendingReasonMissingIdentity = "missing_attempt_identity"
	PendingReasonMissingDigest   = "missing_claim_digest"
	PendingReasonPathEscape      = "path_escapes_resource_root"
	PendingReasonResourceMissing = "resource_missing"
	PendingReasonResourceInvalid = "resource_unreadable"
	PendingReasonDigestMismatch  = "digest_mismatch"
	PendingReasonSizeMismatch    = "size_mismatch"
	PendingReasonBindingConflict = "binding_conflict"
	PendingReasonOrphanResource  = "orphan_resource"
)

// PendingArtifact is an unproven resource claim (or an unclaimed resource
// observed on disk). It is the migration's safe holding state.
type PendingArtifact struct {
	ID             string    `json:"id"`
	RunID          string    `json:"run_id,omitempty"`
	StepID         string    `json:"step_id,omitempty"`
	AttemptID      string    `json:"attempt_id,omitempty"`
	Path           string    `json:"path"`
	ClaimedDigest  string    `json:"claimed_digest,omitempty"`
	ObservedDigest string    `json:"observed_digest,omitempty"`
	ObservedSize   int64     `json:"observed_size,omitempty"`
	Reason         string    `json:"reason"`
	Detail         string    `json:"detail,omitempty"`
	Source         string    `json:"source"`
	SourceLine     int       `json:"source_line,omitempty"`
	Status         string    `json:"status"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// PendingID returns the deterministic queue identity for a claim. The same
// legacy claim re-processed by a reentrant migration maps to the same file, so
// re-runs never duplicate queue entries.
func PendingID(runID, stepID, attemptID, path string) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{runID, stepID, attemptID, filepath.ToSlash(path)}, "\x00")))
	return "pending-" + hex.EncodeToString(sum[:])[:20]
}

func (s *Store) pendingPath(runID, id string) string {
	return filepath.Join(s.root, "pending", safe(runID), safe(id)+".json")
}

// SavePending upserts a pending record atomically. The original CreatedAt is
// preserved when the same deterministic claim is re-reported.
func (s *Store) SavePending(p PendingArtifact) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p.ID == "" {
		p.ID = PendingID(p.RunID, p.StepID, p.AttemptID, p.Path)
	}
	if p.Status == "" {
		p.Status = PendingStatusPending
	}
	now := time.Now().UTC()
	if p.CreatedAt.IsZero() {
		p.CreatedAt = now
	}
	p.UpdatedAt = now
	path := s.pendingPath(p.RunID, p.ID)
	if current, err := os.ReadFile(path); err == nil {
		var existing PendingArtifact
		if json.Unmarshal(current, &existing) == nil && !existing.CreatedAt.IsZero() {
			p.CreatedAt = existing.CreatedAt
		}
	}
	b, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(path, b)
}

// DeletePending removes a pending record after its claim became provable. A
// missing record is not an error.
func (s *Store) DeletePending(runID, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id == "" {
		return nil
	}
	err := os.Remove(s.pendingPath(runID, id))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// GetPending loads one pending record.
func (s *Store) GetPending(runID, id string) (PendingArtifact, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, err := os.ReadFile(s.pendingPath(runID, id))
	if err != nil {
		return PendingArtifact{}, err
	}
	var p PendingArtifact
	if err := json.Unmarshal(b, &p); err != nil {
		return PendingArtifact{}, err
	}
	return p, nil
}

// ListPending returns all pending records for a run. RunID "" lists orphan
// records not attributed to any run.
func (s *Store) ListPending(runID string) ([]PendingArtifact, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	dir := filepath.Join(s.root, "pending", safe(runID))
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	result := make([]PendingArtifact, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, err
		}
		var p PendingArtifact
		if err := json.Unmarshal(b, &p); err != nil {
			return nil, err
		}
		result = append(result, p)
	}
	sortPending(result)
	return result, nil
}

// ListAllPending returns every pending record across all runs.
func (s *Store) ListAllPending() ([]PendingArtifact, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	root := filepath.Join(s.root, "pending")
	runDirs, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var result []PendingArtifact
	for _, rd := range runDirs {
		if !rd.IsDir() {
			continue
		}
		entries, err := os.ReadDir(filepath.Join(root, rd.Name()))
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
				continue
			}
			b, err := os.ReadFile(filepath.Join(root, rd.Name(), entry.Name()))
			if err != nil {
				return nil, err
			}
			var p PendingArtifact
			if err := json.Unmarshal(b, &p); err != nil {
				return nil, err
			}
			result = append(result, p)
		}
	}
	sortPending(result)
	return result, nil
}

func sortPending(result []PendingArtifact) {
	sort.Slice(result, func(i, k int) bool {
		if result[i].RunID != result[k].RunID {
			return result[i].RunID < result[k].RunID
		}
		if result[i].StepID != result[k].StepID {
			return result[i].StepID < result[k].StepID
		}
		return result[i].Path < result[k].Path
	})
}

// AllBoundResourcePaths returns the relative resource paths currently covered
// by bindings of any run. It is used by orphan scans.
func (s *Store) AllBoundResourcePaths() (map[string]bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	root := filepath.Join(s.root, "bindings")
	paths := map[string]bool{}
	runDirs, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return paths, nil
	}
	if err != nil {
		return nil, err
	}
	for _, rd := range runDirs {
		if !rd.IsDir() {
			continue
		}
		entries, err := os.ReadDir(filepath.Join(root, rd.Name()))
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
				continue
			}
			b, err := os.ReadFile(filepath.Join(root, rd.Name(), entry.Name()))
			if err != nil {
				return nil, err
			}
			var binding model.Binding
			if json.Unmarshal(b, &binding) == nil && binding.Mode != model.CompensateSemantic && binding.Path != "" {
				paths[filepath.ToSlash(filepath.Clean(binding.Path))] = true
			}
		}
	}
	return paths, nil
}
