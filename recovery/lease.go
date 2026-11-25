package recovery

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

type Lease struct {
	Owner      string    `json:"owner"`
	Generation uint64    `json:"generation"`
	ExpiresAt  time.Time `json:"expires_at"`
}

type LeaseStore struct {
	root string
	mu   sync.Mutex
	now  func() time.Time
}

func NewLeaseStore(root string) *LeaseStore { return &LeaseStore{root: root, now: time.Now} }

func (s *LeaseStore) Acquire(runID, owner string, ttl time.Duration) (Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if owner == "" || ttl <= 0 {
		return Lease{}, errors.New("lease owner and positive ttl are required")
	}
	dir := filepath.Join(s.root, "runs", safeName(runID))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return Lease{}, err
	}
	path := filepath.Join(dir, "lease.json")
	var current Lease
	if b, err := os.ReadFile(path); err == nil {
		_ = json.Unmarshal(b, &current)
	}
	now := s.now().UTC()
	if current.Owner != "" && current.Owner != owner && current.ExpiresAt.After(now) {
		return Lease{}, ErrLeaseHeld
	}
	generation := current.Generation + 1
	lease := Lease{Owner: owner, Generation: generation, ExpiresAt: now.Add(ttl)}
	b, _ := json.MarshalIndent(lease, "", "  ")
	if err := writeAtomic(path, b, 0o644); err != nil {
		return Lease{}, err
	}
	return lease, nil
}

func (s *LeaseStore) Validate(runID string, generation uint64, owner string) error {
	b, err := os.ReadFile(filepath.Join(s.root, "runs", safeName(runID), "lease.json"))
	if err != nil {
		return err
	}
	var lease Lease
	if err := json.Unmarshal(b, &lease); err != nil {
		return err
	}
	if lease.Owner != owner || lease.Generation != generation || !lease.ExpiresAt.After(s.now().UTC()) {
		return errors.New("stale lease fence: generation=" + strconv.FormatUint(generation, 10))
	}
	return nil
}

func (s *LeaseStore) Release(runID, owner string, generation uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	path := filepath.Join(s.root, "runs", safeName(runID), "lease.json")
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var lease Lease
	if err := json.Unmarshal(b, &lease); err != nil {
		return err
	}
	if lease.Owner != owner || lease.Generation != generation {
		return errors.New("cannot release a different lease generation")
	}
	return os.Remove(path)
}
