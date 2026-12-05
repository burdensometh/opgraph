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

// Fence is the fencing token every mutating operation must present. Only the
// holder of the newest lease generation may dispatch work, append events or
// perform external effects.
type Fence struct {
	Generation uint64 `json:"generation"`
	Owner      string `json:"owner,omitempty"`
}

type Lease struct {
	Owner      string    `json:"owner"`
	Generation uint64    `json:"generation"`
	ExpiresAt  time.Time `json:"expires_at"`
	// Released marks the lease as surrendered without deleting it, so the
	// generation high-water mark survives an orderly release.
	Released bool `json:"released,omitempty"`
}

type LeaseStore struct {
	root string
	mu   sync.Mutex
	now  func() time.Time
}

func NewLeaseStore(root string) *LeaseStore {
	return &LeaseStore{root: root, now: time.Now}
}

// WithClock overrides the clock used for expiry decisions, primarily so the
// scheduler and its tests can drive lease expiry deterministically.
func (s *LeaseStore) WithClock(now func() time.Time) *LeaseStore {
	s.now = now
	return s
}

func (s *LeaseStore) leasePath(runID string) string {
	return filepath.Join(s.root, "runs", safeName(runID), "lease.json")
}

func (s *LeaseStore) read(path string) (Lease, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Lease{}, err
	}
	var lease Lease
	if err := json.Unmarshal(b, &lease); err != nil {
		return Lease{}, err
	}
	return lease, nil
}

func (s *LeaseStore) write(path string, lease Lease) error {
	b, err := json.MarshalIndent(lease, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(path, b, 0o644)
}

// Current returns the durable lease record for a run, including released and
// expired records, so callers can inspect the generation high-water mark.
func (s *LeaseStore) Current(runID string) (Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.read(s.leasePath(runID))
}

// Acquire grants the next generation for the run. A live lease owned by
// somebody else is rejected. Expired or released leases may be taken over; in
// every case the generation strictly increases and is never reset, even after
// a release.
func (s *LeaseStore) Acquire(runID, owner string, ttl time.Duration) (Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if owner == "" || ttl <= 0 {
		return Lease{}, errors.New("lease owner and positive ttl are required")
	}
	path := s.leasePath(runID)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return Lease{}, err
	}
	current, err := s.read(path)
	switch {
	case err == nil:
		now := s.now().UTC()
		// A live lease owned by someone else cannot be taken. Expired or
		// released leases are free for any owner; in every case the generation
		// strictly increases and is never reset.
		if !current.Released && current.Owner != owner && current.ExpiresAt.After(now) {
			return Lease{}, ErrLeaseHeld
		}
	case errors.Is(err, os.ErrNotExist):
		// First lease for this run.
	default:
		return Lease{}, err
	}
	lease := Lease{Owner: owner, Generation: current.Generation + 1, ExpiresAt: s.now().UTC().Add(ttl)}
	if err := s.write(path, lease); err != nil {
		return Lease{}, err
	}
	return lease, nil
}

// Renew extends the expiry of an exact (owner, generation) match. It is a
// compare-and-swap: a superseded, released or expired lease is refused rather
// than overwritten, so an old holder can never extend a newer lease.
func (s *LeaseStore) Renew(runID, owner string, generation uint64, ttl time.Duration) (Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if owner == "" || ttl <= 0 {
		return Lease{}, errors.New("lease owner and positive ttl are required")
	}
	path := s.leasePath(runID)
	lease, err := s.read(path)
	if errors.Is(err, os.ErrNotExist) {
		return Lease{}, ErrLeaseFenced
	}
	if err != nil {
		return Lease{}, err
	}
	if lease.Owner != owner || lease.Generation != generation {
		return Lease{}, ErrLeaseFenced
	}
	if lease.Released {
		return Lease{}, ErrLeaseReleased
	}
	now := s.now().UTC()
	if !lease.ExpiresAt.After(now) {
		return Lease{}, ErrLeaseExpired
	}
	lease.ExpiresAt = now.Add(ttl)
	if err := s.write(path, lease); err != nil {
		return Lease{}, err
	}
	return lease, nil
}

// Validate is the fence gate for mutating operations. It fails closed: a
// missing lease, a mismatched or superseded generation, a released lease or an
// expired lease all deny the operation.
func (s *LeaseStore) Validate(runID string, fence Fence) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if fence.Generation == 0 || fence.Owner == "" {
		return errors.New("a non-zero lease fence is required")
	}
	path := s.leasePath(runID)
	lease, err := s.read(path)
	if errors.Is(err, os.ErrNotExist) {
		return ErrLeaseFenced
	}
	if err != nil {
		return err
	}
	if lease.Owner != fence.Owner || lease.Generation != fence.Generation {
		return ErrLeaseFenced
	}
	if lease.Released {
		return ErrLeaseReleased
	}
	if !lease.ExpiresAt.After(s.now().UTC()) {
		return ErrLeaseExpired
	}
	return nil
}

// Release surrenders an exact (owner, generation) match. A newer lease is
// never touched: the call returns ErrLeaseFenced and the current record stays
// in place. The record is marked released rather than deleted so that the
// generation counter remains a durable high-water mark.
func (s *LeaseStore) Release(runID, owner string, generation uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	path := s.leasePath(runID)
	lease, err := s.read(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if lease.Owner != owner || lease.Generation != generation {
		if lease.Generation > generation {
			return ErrLeaseFenced
		}
		return errors.New("cannot release a different lease generation: held=" + strconv.FormatUint(lease.Generation, 10) + " asked=" + strconv.FormatUint(generation, 10))
	}
	if lease.Released {
		return nil
	}
	lease.Released = true
	return s.write(path, lease)
}
