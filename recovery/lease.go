package recovery

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"opgraph/model"
)

type Lease struct {
	Tenant     string    `json:"tenant,omitempty"`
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

// leaseDir resolves the per-run lease directory inside the tenant boundary.
// The default tenant keeps the historical state/runs/<run> location.
func (s *LeaseStore) leaseDir(tenant, runID string) string {
	t := model.NormalizeTenant(tenant)
	if t == model.DefaultTenant {
		return filepath.Join(s.root, "runs", safeName(runID))
	}
	return filepath.Join(s.root, "tenants", safeName(t), "runs", safeName(runID))
}

func (s *LeaseStore) Acquire(runID, owner string, ttl time.Duration) (Lease, error) {
	return s.AcquireTenant("", runID, owner, ttl)
}

func (s *LeaseStore) AcquireTenant(tenant, runID, owner string, ttl time.Duration) (Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if owner == "" || ttl <= 0 {
		return Lease{}, errors.New("lease owner and positive ttl are required")
	}
	tenant = model.NormalizeTenant(tenant)
	dir := s.leaseDir(tenant, runID)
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
	lease := Lease{Tenant: tenant, Owner: owner, Generation: generation, ExpiresAt: now.Add(ttl)}
	b, _ := json.MarshalIndent(lease, "", "  ")
	if err := writeAtomic(path, b, 0o644); err != nil {
		return Lease{}, err
	}
	return lease, nil
}

func (s *LeaseStore) Validate(runID string, generation uint64, owner string) error {
	return s.ValidateTenant("", runID, generation, owner)
}

func (s *LeaseStore) ValidateTenant(tenant, runID string, generation uint64, owner string) error {
	b, err := os.ReadFile(filepath.Join(s.leaseDir(tenant, runID), "lease.json"))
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
	return s.ReleaseTenant("", runID, owner, generation)
}

func (s *LeaseStore) ReleaseTenant(tenant, runID, owner string, generation uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	path := filepath.Join(s.leaseDir(tenant, runID), "lease.json")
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
