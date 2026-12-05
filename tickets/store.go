// Package tickets persists manual-resolution tickets. A ticket blocks a run
// until a business operator confirms the remediation of a compensation that
// must not be declared complete automatically. Confirmations carry the ticket
// version they were issued against; a stale version or an expired ticket never
// unblocks the run.
package tickets

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"opgraph/model"
)

var (
	ErrTicketNotFound = errors.New("manual ticket not found")
	ErrTicketClosed   = errors.New("manual ticket is already resolved")
	ErrTicketVersion  = errors.New("decision does not carry the current ticket version")
	ErrTicketExpired  = errors.New("manual ticket expired before confirmation")
)

const expiredNote = "ticket expired before a confirmation arrived"

type Store struct {
	root string
	mu   sync.Mutex
	now  func() time.Time
}

func New(root string) (*Store, error) {
	if root == "" {
		return nil, errors.New("ticket store root is required")
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	return &Store{root: root, now: time.Now}, nil
}

// Open creates a ticket. Creation is idempotent on the ticket id so a crashed
// compensation pass never issues a duplicate or resets a resolved ticket.
func (s *Store) Open(ticket model.ManualTicket) (model.ManualTicket, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ticket.ID == "" || ticket.RunID == "" || ticket.StepID == "" || ticket.AttemptID == "" {
		return model.ManualTicket{}, errors.New("ticket identity is incomplete")
	}
	if ticket.SuggestedAction == "" || ticket.ConfirmationCondition == "" {
		return model.ManualTicket{}, errors.New("ticket requires a suggested action and a confirmation condition")
	}
	if ticket.ExpiresAt.IsZero() {
		return model.ManualTicket{}, errors.New("ticket requires an expiry deadline")
	}
	if existing, err := s.getLocked(ticket.RunID, ticket.ID); err == nil {
		return existing, nil
	}
	ticket.Version = 1
	ticket.Status = model.TicketOpen
	ticket.CreatedAt = s.now().UTC()
	if err := s.saveLocked(ticket); err != nil {
		return model.ManualTicket{}, err
	}
	return ticket, nil
}

func (s *Store) Get(runID, ticketID string) (model.ManualTicket, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.getLocked(runID, ticketID)
}

func (s *Store) List(runID string) ([]model.ManualTicket, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listLocked(runID)
}

// OpenTickets returns tickets still waiting for a decision. Expiry is applied
// lazily by ExpireDue, Confirm and Reject, so an open ticket may already be
// past its deadline until the next interaction sweeps it.
func (s *Store) OpenTickets(runID string) ([]model.ManualTicket, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	all, err := s.listLocked(runID)
	if err != nil {
		return nil, err
	}
	open := make([]model.ManualTicket, 0, len(all))
	for _, t := range all {
		if t.Status == model.TicketOpen {
			open = append(open, t)
		}
	}
	return open, nil
}

// Confirm accepts the remediation. The decision must carry the current ticket
// version; a stale version or an expired deadline refuses to unblock the run.
func (s *Store) Confirm(runID, ticketID string, version int, by, note string) (model.ManualTicket, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.decisionLocked(runID, ticketID, version)
	if err != nil {
		return t, err
	}
	t.Status = model.TicketConfirmed
	t.ResolvedBy = by
	t.ResolutionNote = note
	t.ResolvedAt = s.now().UTC()
	if err := s.saveLocked(t); err != nil {
		return model.ManualTicket{}, err
	}
	return t, nil
}

// Reject refuses the remediation. The run keeps an explainable terminal state
// instead of completing; the reason is recorded on the ticket.
func (s *Store) Reject(runID, ticketID string, version int, by, reason string) (model.ManualTicket, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.decisionLocked(runID, ticketID, version)
	if err != nil {
		return t, err
	}
	t.Status = model.TicketRejected
	t.ResolvedBy = by
	t.ResolutionNote = reason
	t.ResolvedAt = s.now().UTC()
	if err := s.saveLocked(t); err != nil {
		return model.ManualTicket{}, err
	}
	return t, nil
}

// Reissue replaces the suggested action, confirmation condition or deadline
// and bumps the version, which invalidates every confirmation issued against
// an older version. Empty fields keep their current values.
func (s *Store) Reissue(runID, ticketID, action, condition string, ttl time.Duration) (model.ManualTicket, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.getLocked(runID, ticketID)
	if err != nil {
		return model.ManualTicket{}, err
	}
	if t.Status != model.TicketOpen {
		return t, ErrTicketClosed
	}
	if s.expiredLocked(t) {
		t.Status = model.TicketExpired
		t.ResolutionNote = expiredNote
		t.ResolvedAt = s.now().UTC()
		_ = s.saveLocked(t)
		return t, ErrTicketExpired
	}
	if action != "" {
		t.SuggestedAction = action
	}
	if condition != "" {
		t.ConfirmationCondition = condition
	}
	if ttl > 0 {
		t.ExpiresAt = s.now().UTC().Add(ttl)
	}
	t.Version++
	if err := s.saveLocked(t); err != nil {
		return model.ManualTicket{}, err
	}
	return t, nil
}

// ExpireDue transitions every open ticket past its deadline to expired and
// returns the tickets that changed, so the caller can record terminal events.
func (s *Store) ExpireDue(runID string) ([]model.ManualTicket, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	all, err := s.listLocked(runID)
	if err != nil {
		return nil, err
	}
	expired := make([]model.ManualTicket, 0)
	for _, t := range all {
		if t.Status != model.TicketOpen || !s.expiredLocked(t) {
			continue
		}
		t.Status = model.TicketExpired
		t.ResolutionNote = expiredNote
		t.ResolvedAt = s.now().UTC()
		if err := s.saveLocked(t); err != nil {
			return nil, err
		}
		expired = append(expired, t)
	}
	return expired, nil
}

// decisionLocked applies the checks shared by Confirm and Reject: the ticket
// must be open, must not be past its deadline, and the decision must carry the
// current version. Expiry is persisted lazily on first observation.
func (s *Store) decisionLocked(runID, ticketID string, version int) (model.ManualTicket, error) {
	t, err := s.getLocked(runID, ticketID)
	if err != nil {
		return model.ManualTicket{}, err
	}
	if t.Status != model.TicketOpen {
		return t, ErrTicketClosed
	}
	if s.expiredLocked(t) {
		t.Status = model.TicketExpired
		t.ResolutionNote = expiredNote
		t.ResolvedAt = s.now().UTC()
		_ = s.saveLocked(t)
		return t, ErrTicketExpired
	}
	if version != t.Version {
		return t, ErrTicketVersion
	}
	return t, nil
}

func (s *Store) expiredLocked(t model.ManualTicket) bool {
	return !t.ExpiresAt.After(s.now().UTC())
}

func (s *Store) getLocked(runID, ticketID string) (model.ManualTicket, error) {
	b, err := os.ReadFile(s.path(runID, ticketID))
	if errors.Is(err, os.ErrNotExist) {
		return model.ManualTicket{}, ErrTicketNotFound
	}
	if err != nil {
		return model.ManualTicket{}, err
	}
	var t model.ManualTicket
	if err := json.Unmarshal(b, &t); err != nil {
		return model.ManualTicket{}, err
	}
	return t, nil
}

func (s *Store) listLocked(runID string) ([]model.ManualTicket, error) {
	dir := filepath.Join(s.root, safe(runID))
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	result := make([]model.ManualTicket, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, err
		}
		var t model.ManualTicket
		if err := json.Unmarshal(b, &t); err != nil {
			return nil, err
		}
		result = append(result, t)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].CreatedAt.Before(result[j].CreatedAt) })
	return result, nil
}

func (s *Store) saveLocked(t model.ManualTicket) error {
	b, err := json.MarshalIndent(t, "", "  ")
	if err != nil {
		return err
	}
	path := s.path(t.RunID, t.ID)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".ticket-*")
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

func (s *Store) path(runID, ticketID string) string {
	return filepath.Join(s.root, safe(runID), safe(ticketID)+".json")
}

func safe(v string) string {
	var b strings.Builder
	for _, r := range v {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "_"
	}
	return b.String()
}
