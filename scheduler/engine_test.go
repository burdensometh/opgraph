package scheduler

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"opgraph/attempts"
	"opgraph/model"
	"opgraph/tickets"
)

func demoDefinition() model.Definition {
	return model.Definition{ID: "demo", Version: 1, Steps: []model.StepSpec{
		{ID: "prepare", Operation: model.Operation{Kind: "write_file", Path: "prepared.txt", Content: "ready"}},
		{ID: "publish", DependsOn: []string{"prepare"}, Operation: model.Operation{Kind: "append_file", Path: "ledger.txt", Content: "published\n"}},
		{ID: "receipt", DependsOn: []string{"publish"}, Operation: model.Operation{Kind: "synthesize", Content: "receipt-1"}},
		{ID: "independent", Operation: model.Operation{Kind: "write_file", Path: "independent.txt", Content: "kept"}},
	}}
}

func TestEngineCompletesAndExposesArtifacts(t *testing.T) {
	root := t.TempDir()
	e, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("r1", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "r1")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	bindings, err := e.Bindings("r1")
	if err != nil || len(bindings) != 4 {
		t.Fatalf("bindings=%d err=%v", len(bindings), err)
	}
	if got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "prepared.txt")); err != nil || string(got) != "ready" {
		t.Fatalf("prepared=%q err=%v", got, err)
	}
}

func TestResumeReconcilesEffectWithoutRepeatingIt(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"r2/prepare/after_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("r2", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "r2")
	if err != nil {
		t.Fatal(err)
	}
	if state.Steps["prepare"].Status != model.StepRunning {
		t.Fatalf("expected ambiguous running state, got %s", state.Steps["prepare"].Status)
	}
	state, err = e.Resume(context.Background(), "r2")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "prepared.txt"))
	if err != nil || string(got) != "ready" {
		t.Fatalf("effect repeated or missing: %q %v", got, err)
	}
}

func TestFailureCompensatesAncestorsAndKeepsIndependentBranch(t *testing.T) {
	root := t.TempDir()
	faults := attempts.NewScriptedFaults(map[string]int{"r3/publish/before_effect": 1})
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("r3", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "r3")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("status=%s", state.Status)
	}
	_, err = os.Stat(filepath.Join(root, "artifacts", "resources", "prepared.txt"))
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ancestor effect was not removed: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(root, "artifacts", "resources", "independent.txt"))
	if err != nil || string(got) != "kept" {
		t.Fatalf("independent branch lost: %q %v", got, err)
	}
}

func confirmationDefinition(ttlSeconds int64) model.Definition {
	return model.Definition{ID: "confirm-demo", Version: 1, Steps: []model.StepSpec{
		{ID: "prepare", Operation: model.Operation{Kind: "write_file", Path: "prep.txt", Content: "ready"}},
		{ID: "report", DependsOn: []string{"prepare"}, Operation: model.Operation{Kind: "synthesize", Content: "quarterly-report"}, Confirmation: &model.ConfirmationPolicy{SuggestedAction: "tell finance to drop the report", ConfirmationCondition: "finance confirms the report was purged", TTLSeconds: ttlSeconds}},
		{ID: "notify", DependsOn: []string{"report"}, Operation: model.Operation{Kind: "write_file", Path: "notify.txt", Content: "sent"}},
	}}
}

func runToManual(t *testing.T, runID string, def model.Definition) *Engine {
	t.Helper()
	faults := attempts.NewScriptedFaults(map[string]int{runID + "/notify/before_effect": 1})
	e, err := Open(t.TempDir(), faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun(runID, def); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), runID)
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunManual {
		t.Fatalf("status=%s, want manual_resolution", state.Status)
	}
	return e
}

func onlyTicket(t *testing.T, e *Engine, runID string) model.ManualTicket {
	t.Helper()
	tickets, err := e.Tickets(runID)
	if err != nil {
		t.Fatal(err)
	}
	if len(tickets) != 1 {
		t.Fatalf("tickets=%d", len(tickets))
	}
	return tickets[0]
}

func TestSemanticCompensationOpensTicketInsteadOfCompleting(t *testing.T) {
	e := runToManual(t, "rm-1", confirmationDefinition(3600))
	state, err := e.State("rm-1")
	if err != nil {
		t.Fatal(err)
	}
	if state.Steps["report"].Status != model.StepManual {
		t.Fatalf("report=%s", state.Steps["report"].Status)
	}
	if state.Steps["prepare"].Status != model.StepCompensated {
		t.Fatalf("prepare=%s", state.Steps["prepare"].Status)
	}
	ticket := onlyTicket(t, e, "rm-1")
	if ticket.Status != model.TicketOpen || ticket.Version != 1 || ticket.StepID != "report" {
		t.Fatalf("ticket=%#v", ticket)
	}
	effect := ticket.OriginalEffect
	if effect.Path != "synthetic://report" || effect.Mode != model.CompensateSemantic || effect.ReceiptOutcome != "semantic_compensation" {
		t.Fatalf("original effect=%#v", effect)
	}
	sum := sha256.Sum256([]byte("quarterly-report"))
	if effect.Digest != hex.EncodeToString(sum[:]) {
		t.Fatalf("digest=%s", effect.Digest)
	}
	if ticket.SuggestedAction != "tell finance to drop the report" || ticket.ConfirmationCondition != "finance confirms the report was purged" {
		t.Fatalf("ticket text=%q %q", ticket.SuggestedAction, ticket.ConfirmationCondition)
	}
	if ticket.ExpiresAt.IsZero() {
		t.Fatal("ticket has no deadline")
	}
}

func TestStaleTicketVersionDoesNotUnlockRun(t *testing.T) {
	e := runToManual(t, "rm-2", confirmationDefinition(3600))
	ticket := onlyTicket(t, e, "rm-2")
	if _, err := e.ConfirmTicket("rm-2", ticket.ID, ticket.Version+1, "ops-jane", ""); !errors.Is(err, tickets.ErrTicketVersion) {
		t.Fatalf("stale version: got %v", err)
	}
	state, err := e.State("rm-2")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunManual || state.Steps["report"].Status != model.StepManual {
		t.Fatalf("stale confirmation unlocked the run: %s", state.Status)
	}
	state, err = e.ConfirmTicket("rm-2", ticket.ID, ticket.Version, "ops-jane", "purged")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated || state.Steps["report"].Status != model.StepCompensated {
		t.Fatalf("after confirm: run=%s report=%s", state.Status, state.Steps["report"].Status)
	}
	confirmed, err := e.Tickets("rm-2")
	if err != nil || confirmed[0].Status != model.TicketConfirmed || confirmed[0].ResolvedBy != "ops-jane" {
		t.Fatalf("ticket=%#v err=%v", confirmed, err)
	}
}

func TestConfirmationResumesOnlyNodesBlockedByThatTicket(t *testing.T) {
	def := model.Definition{ID: "two-tickets", Version: 1, Steps: []model.StepSpec{
		{ID: "alpha", Operation: model.Operation{Kind: "synthesize", Content: "alpha-out"}, Confirmation: &model.ConfirmationPolicy{}},
		{ID: "beta", Operation: model.Operation{Kind: "synthesize", Content: "beta-out"}, Confirmation: &model.ConfirmationPolicy{}},
		{ID: "join", DependsOn: []string{"alpha", "beta"}, Operation: model.Operation{Kind: "write_file", Path: "join.txt", Content: "joined"}},
	}}
	faults := attempts.NewScriptedFaults(map[string]int{"rm-3/join/before_effect": 1})
	e, err := Open(t.TempDir(), faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("rm-3", def); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "rm-3")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunManual {
		t.Fatalf("status=%s", state.Status)
	}
	all, err := e.Tickets("rm-3")
	if err != nil || len(all) != 2 {
		t.Fatalf("tickets=%d err=%v", len(all), err)
	}
	byStep := map[string]model.ManualTicket{}
	for _, ticket := range all {
		byStep[ticket.StepID] = ticket
	}
	state, err = e.ConfirmTicket("rm-3", byStep["alpha"].ID, byStep["alpha"].Version, "ops-jane", "alpha purged")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunManual {
		t.Fatalf("run escaped manual state with one ticket open: %s", state.Status)
	}
	if state.Steps["alpha"].Status != model.StepCompensated {
		t.Fatalf("alpha=%s", state.Steps["alpha"].Status)
	}
	if state.Steps["beta"].Status != model.StepManual {
		t.Fatalf("beta was unblocked by another ticket: %s", state.Steps["beta"].Status)
	}
	state, err = e.ConfirmTicket("rm-3", byStep["beta"].ID, byStep["beta"].Version, "ops-jane", "beta purged")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("status=%s", state.Status)
	}
}

func TestRejectedTicketKeepsExplainableTerminalState(t *testing.T) {
	e := runToManual(t, "rm-4", confirmationDefinition(3600))
	ticket := onlyTicket(t, e, "rm-4")
	state, err := e.RejectTicket("rm-4", ticket.ID, ticket.Version, "ops-bob", "business keeps the report")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunFailed {
		t.Fatalf("status=%s", state.Status)
	}
	if state.TerminalReason == "" || !strings.Contains(state.TerminalReason, "rejected") || !strings.Contains(state.TerminalReason, ticket.ID) {
		t.Fatalf("terminal reason=%q", state.TerminalReason)
	}
	if !strings.Contains(state.Steps["report"].Error, "rejected") {
		t.Fatalf("step explanation=%q", state.Steps["report"].Error)
	}
	state, err = e.Resume(context.Background(), "rm-4")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunFailed {
		t.Fatalf("terminal state was not stable: %s", state.Status)
	}
	if _, err := e.ConfirmTicket("rm-4", ticket.ID, ticket.Version, "ops-jane", ""); !errors.Is(err, tickets.ErrTicketClosed) {
		t.Fatalf("confirm after reject: got %v", err)
	}
}

func TestExpiredConfirmationDoesNotUnlockRun(t *testing.T) {
	e := runToManual(t, "rm-5", confirmationDefinition(1))
	ticket := onlyTicket(t, e, "rm-5")
	time.Sleep(1100 * time.Millisecond)
	if _, err := e.ConfirmTicket("rm-5", ticket.ID, ticket.Version, "ops-jane", "late"); !errors.Is(err, tickets.ErrTicketExpired) {
		t.Fatalf("expired confirm: got %v", err)
	}
	state, err := e.State("rm-5")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunFailed || !strings.Contains(state.TerminalReason, "expired") {
		t.Fatalf("run=%s reason=%q", state.Status, state.TerminalReason)
	}
	if state.Steps["report"].Status != model.StepManual {
		t.Fatalf("report=%s", state.Steps["report"].Status)
	}
}

func TestResumeSweepsExpiredTicketsToTerminal(t *testing.T) {
	e := runToManual(t, "rm-6", confirmationDefinition(1))
	ticket := onlyTicket(t, e, "rm-6")
	time.Sleep(1100 * time.Millisecond)
	state, err := e.Resume(context.Background(), "rm-6")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunFailed || !strings.Contains(state.TerminalReason, ticket.ID) {
		t.Fatalf("run=%s reason=%q", state.Status, state.TerminalReason)
	}
	expired, err := e.Tickets("rm-6")
	if err != nil || expired[0].Status != model.TicketExpired {
		t.Fatalf("ticket=%#v err=%v", expired, err)
	}
}

func TestReissuedTicketInvalidatesEarlierConfirmations(t *testing.T) {
	e := runToManual(t, "rm-7", confirmationDefinition(3600))
	ticket := onlyTicket(t, e, "rm-7")
	reissued, err := e.ReissueTicket("rm-7", ticket.ID, "purge and re-key the extract", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if reissued.Version != 2 || reissued.SuggestedAction != "purge and re-key the extract" {
		t.Fatalf("reissued=%#v", reissued)
	}
	if _, err := e.ConfirmTicket("rm-7", ticket.ID, 1, "ops-jane", ""); !errors.Is(err, tickets.ErrTicketVersion) {
		t.Fatalf("pre-reissue version: got %v", err)
	}
	state, err := e.ConfirmTicket("rm-7", ticket.ID, 2, "ops-jane", "re-keyed")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("status=%s", state.Status)
	}
}

func TestSemanticCompensationWithoutPolicyStillCompletes(t *testing.T) {
	def := model.Definition{ID: "no-policy", Version: 1, Steps: []model.StepSpec{
		{ID: "report", Operation: model.Operation{Kind: "synthesize", Content: "report"}},
		{ID: "notify", DependsOn: []string{"report"}, Operation: model.Operation{Kind: "write_file", Path: "notify.txt", Content: "sent"}},
	}}
	faults := attempts.NewScriptedFaults(map[string]int{"rm-8/notify/before_effect": 1})
	e, err := Open(t.TempDir(), faults)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.CreateRun("rm-8", def); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "rm-8")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("status=%s", state.Status)
	}
	if all, _ := e.Tickets("rm-8"); len(all) != 0 {
		t.Fatalf("unexpected tickets: %#v", all)
	}
}

type corruptingFaults struct {
	key  string
	path string
	done bool
}

func (f *corruptingFaults) Check(runID, stepID string, point attempts.FaultPoint) error {
	if !f.done && runID+"/"+stepID+"/"+string(point) == f.key {
		f.done = true
		if err := os.WriteFile(f.path, []byte("foreign write"), 0o644); err != nil {
			return err
		}
		return errors.New("injected failure")
	}
	return nil
}

func TestPhysicalCompensationConflictOpensTicket(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "artifacts", "resources", "owned.txt")
	faults := &corruptingFaults{key: "rm-9/publish/before_effect", path: target}
	e, err := Open(root, faults)
	if err != nil {
		t.Fatal(err)
	}
	def := model.Definition{ID: "physical", Version: 1, Steps: []model.StepSpec{
		{ID: "prepare", Operation: model.Operation{Kind: "write_file", Path: "owned.txt", Content: "owned"}},
		{ID: "publish", DependsOn: []string{"prepare"}, Operation: model.Operation{Kind: "write_file", Path: "out.txt", Content: "out"}},
	}}
	if _, err = e.CreateRun("rm-9", def); err != nil {
		t.Fatal(err)
	}
	state, err := e.Run(context.Background(), "rm-9")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunManual {
		t.Fatalf("status=%s", state.Status)
	}
	ticket := onlyTicket(t, e, "rm-9")
	if ticket.OriginalEffect.ReceiptOutcome != "manual_resolution" || ticket.OriginalEffect.Mode != model.CompensateDelete {
		t.Fatalf("effect=%#v", ticket.OriginalEffect)
	}
	if got, _ := os.ReadFile(target); string(got) != "foreign write" {
		t.Fatalf("foreign content was deleted: %q", got)
	}
	state, err = e.ConfirmTicket("rm-9", ticket.ID, ticket.Version, "ops-jane", "kept foreign content")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("status=%s", state.Status)
	}
}
