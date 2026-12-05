package tickets

import (
	"errors"
	"testing"
	"time"

	"opgraph/model"
)

func newStore(t *testing.T) *Store {
	t.Helper()
	store, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func sampleTicket(store *Store) model.ManualTicket {
	return model.ManualTicket{
		ID: "ticket-report-1", RunID: "run-1", StepID: "report", AttemptID: "report-1",
		OriginalEffect: model.EffectSummary{
			Path: "synthetic://report", Digest: "abc123", Size: 3,
			Mode: model.CompensateSemantic, ReceiptOutcome: "semantic_compensation",
			ReceiptExplanation: "synthetic output is immutable",
		},
		SuggestedAction:       "purge the report downstream",
		ConfirmationCondition: "finance confirms the purge",
		ExpiresAt:             store.now().Add(time.Hour),
	}
}

func TestOpenIsIdempotentAndNeverResets(t *testing.T) {
	store := newStore(t)
	first, err := store.Open(sampleTicket(store))
	if err != nil {
		t.Fatal(err)
	}
	if first.Version != 1 || first.Status != model.TicketOpen {
		t.Fatalf("version=%d status=%s", first.Version, first.Status)
	}
	again, err := store.Open(sampleTicket(store))
	if err != nil {
		t.Fatal(err)
	}
	if again.CreatedAt != first.CreatedAt || again.Version != 1 {
		t.Fatalf("reopen changed the ticket: %#v", again)
	}
	if _, err := store.Confirm("run-1", first.ID, 1, "ops-jane", "purged"); err != nil {
		t.Fatal(err)
	}
	after, err := store.Open(sampleTicket(store))
	if err != nil {
		t.Fatal(err)
	}
	if after.Status != model.TicketConfirmed || after.ResolvedBy != "ops-jane" {
		t.Fatalf("reopen reset a resolved ticket: %#v", after)
	}
}

func TestConfirmRequiresCurrentVersion(t *testing.T) {
	store := newStore(t)
	ticket, err := store.Open(sampleTicket(store))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Confirm("run-1", ticket.ID, ticket.Version+1, "ops-jane", ""); !errors.Is(err, ErrTicketVersion) {
		t.Fatalf("stale version: got %v", err)
	}
	open, _ := store.OpenTickets("run-1")
	if len(open) != 1 {
		t.Fatalf("stale confirmation changed the ticket: %#v", open)
	}
	confirmed, err := store.Confirm("run-1", ticket.ID, ticket.Version, "ops-jane", "purge verified")
	if err != nil {
		t.Fatal(err)
	}
	if confirmed.Status != model.TicketConfirmed || confirmed.ResolutionNote != "purge verified" || confirmed.ResolvedAt.IsZero() {
		t.Fatalf("ticket=%#v", confirmed)
	}
	if _, err := store.Confirm("run-1", ticket.ID, ticket.Version, "ops-jane", ""); !errors.Is(err, ErrTicketClosed) {
		t.Fatalf("second confirm: got %v", err)
	}
}

func TestExpiredConfirmationDoesNotUnlock(t *testing.T) {
	store := newStore(t)
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	store.now = func() time.Time { return now }
	ticket, err := store.Open(sampleTicket(store))
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Hour)
	if _, err := store.Confirm("run-1", ticket.ID, ticket.Version, "ops-jane", ""); !errors.Is(err, ErrTicketExpired) {
		t.Fatalf("expired confirm: got %v", err)
	}
	expired, err := store.Get("run-1", ticket.ID)
	if err != nil {
		t.Fatal(err)
	}
	if expired.Status != model.TicketExpired {
		t.Fatalf("status=%s", expired.Status)
	}
	if _, err := store.Confirm("run-1", ticket.ID, ticket.Version, "ops-jane", ""); !errors.Is(err, ErrTicketClosed) {
		t.Fatalf("confirm after expiry: got %v", err)
	}
}

func TestRejectRecordsReasonAndCloses(t *testing.T) {
	store := newStore(t)
	ticket, err := store.Open(sampleTicket(store))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Reject("run-1", ticket.ID, ticket.Version+1, "ops-jane", "no"); !errors.Is(err, ErrTicketVersion) {
		t.Fatalf("stale reject: got %v", err)
	}
	rejected, err := store.Reject("run-1", ticket.ID, ticket.Version, "ops-jane", "business keeps the report")
	if err != nil {
		t.Fatal(err)
	}
	if rejected.Status != model.TicketRejected || rejected.ResolutionNote != "business keeps the report" {
		t.Fatalf("ticket=%#v", rejected)
	}
	if _, err := store.Reject("run-1", ticket.ID, ticket.Version, "ops-jane", "again"); !errors.Is(err, ErrTicketClosed) {
		t.Fatalf("second reject: got %v", err)
	}
}

func TestReissueBumpsVersionAndInvalidatesStaleDecisions(t *testing.T) {
	store := newStore(t)
	ticket, err := store.Open(sampleTicket(store))
	if err != nil {
		t.Fatal(err)
	}
	reissued, err := store.Reissue("run-1", ticket.ID, "purge and re-key", "", 2*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if reissued.Version != 2 || reissued.SuggestedAction != "purge and re-key" || reissued.ConfirmationCondition != ticket.ConfirmationCondition {
		t.Fatalf("reissued=%#v", reissued)
	}
	if !reissued.ExpiresAt.After(ticket.ExpiresAt) {
		t.Fatalf("deadline not extended: %s -> %s", ticket.ExpiresAt, reissued.ExpiresAt)
	}
	if _, err := store.Confirm("run-1", ticket.ID, 1, "ops-jane", ""); !errors.Is(err, ErrTicketVersion) {
		t.Fatalf("stale version after reissue: got %v", err)
	}
	if _, err := store.Confirm("run-1", ticket.ID, 2, "ops-jane", "done"); err != nil {
		t.Fatalf("current version refused: %v", err)
	}
}

func TestReissueAfterDeadlineExpires(t *testing.T) {
	store := newStore(t)
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	store.now = func() time.Time { return now }
	ticket, err := store.Open(sampleTicket(store))
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(90 * time.Minute)
	if _, err := store.Reissue("run-1", ticket.ID, "too late", "", time.Hour); !errors.Is(err, ErrTicketExpired) {
		t.Fatalf("reissue after deadline: got %v", err)
	}
}

func TestExpireDueSweepsOnlyDueOpenTickets(t *testing.T) {
	store := newStore(t)
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	store.now = func() time.Time { return now }
	due := sampleTicket(store)
	due.ID, due.AttemptID = "ticket-due", "report-due"
	due.ExpiresAt = now.Add(time.Minute)
	if _, err := store.Open(due); err != nil {
		t.Fatal(err)
	}
	fresh := sampleTicket(store)
	fresh.ID, fresh.AttemptID = "ticket-fresh", "report-fresh"
	fresh.ExpiresAt = now.Add(3 * time.Hour)
	if _, err := store.Open(fresh); err != nil {
		t.Fatal(err)
	}
	closed := sampleTicket(store)
	closed.ID, closed.AttemptID = "ticket-closed", "report-closed"
	closed.ExpiresAt = now.Add(time.Minute)
	if _, err := store.Open(closed); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Confirm("run-1", closed.ID, 1, "ops-jane", ""); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Hour)
	expired, err := store.ExpireDue("run-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(expired) != 1 || expired[0].ID != "ticket-due" {
		t.Fatalf("expired=%#v", expired)
	}
	open, _ := store.OpenTickets("run-1")
	if len(open) != 1 || open[0].ID != "ticket-fresh" {
		t.Fatalf("open=%#v", open)
	}
	kept, _ := store.Get("run-1", "ticket-closed")
	if kept.Status != model.TicketConfirmed {
		t.Fatalf("confirmed ticket was swept: %#v", kept)
	}
}
