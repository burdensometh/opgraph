package scheduler

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"opgraph/artifacts"
	"opgraph/attempts"
	"opgraph/compensation"
	"opgraph/model"
	"opgraph/recovery"
	"opgraph/tickets"
	"opgraph/workflow"
)

var (
	ErrRunExists       = errors.New("run already exists")
	ErrRunNotFound     = errors.New("run not found")
	ErrDefinitionDrift = errors.New("stored definition hash does not match the run")
)

type Engine struct {
	root        string
	journal     *recovery.Journal
	leases      *recovery.LeaseStore
	artifacts   *artifacts.Store
	executor    *attempts.Executor
	compensator *compensation.Manager
	tickets     *tickets.Store
	mu          sync.Mutex
}

func Open(root string, faults attempts.FaultInjector) (*Engine, error) {
	if root == "" {
		return nil, errors.New("engine root is required")
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	journal, err := recovery.NewJournal(filepath.Join(root, "state"))
	if err != nil {
		return nil, err
	}
	artifactStore, err := artifacts.New(filepath.Join(root, "artifacts"))
	if err != nil {
		return nil, err
	}
	executor, err := attempts.NewExecutor(filepath.Join(root, "attempts"), artifactStore, faults)
	if err != nil {
		return nil, err
	}
	manager, err := compensation.New(filepath.Join(root, "compensation"), artifactStore)
	if err != nil {
		return nil, err
	}
	ticketStore, err := tickets.New(filepath.Join(root, "tickets"))
	if err != nil {
		return nil, err
	}
	return &Engine{root: root, journal: journal, leases: recovery.NewLeaseStore(filepath.Join(root, "state")), artifacts: artifactStore, executor: executor, compensator: manager, tickets: ticketStore}, nil
}

func (e *Engine) CreateRun(runID string, def model.Definition) (*model.RunState, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if runID == "" {
		return nil, errors.New("run id is required")
	}
	if events, err := e.journal.Replay(runID); err == nil && len(events) > 0 {
		return nil, ErrRunExists
	}
	g, err := workflow.Build(def)
	if err != nil {
		return nil, err
	}
	snapshot, hash, err := workflow.Snapshot(def)
	if err != nil {
		return nil, err
	}
	if err := e.journal.SaveDefinition(runID, snapshot); err != nil {
		return nil, err
	}
	if _, err := e.journal.Append(runID, "run_created", "", "", createdData{DefinitionID: def.ID, DefinitionHash: hash}); err != nil {
		return nil, err
	}
	events, _ := e.journal.Replay(runID)
	return project(runID, g, events, hash)
}

func (e *Engine) Run(ctx context.Context, runID string) (*model.RunState, error) {
	return e.execute(ctx, runID, false)
}

func (e *Engine) Resume(ctx context.Context, runID string) (*model.RunState, error) {
	return e.execute(ctx, runID, true)
}

func (e *Engine) execute(ctx context.Context, runID string, resume bool) (*model.RunState, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	owner, err := randomID("worker")
	if err != nil {
		return nil, err
	}
	lease, err := e.leases.Acquire(runID, owner, 2*time.Minute)
	if err != nil {
		return nil, err
	}
	defer e.leases.Release(runID, owner, lease.Generation)
	g, hash, err := e.loadGraph(runID)
	if err != nil {
		return nil, err
	}
	events, replayErr := e.journal.Replay(runID)
	if replayErr != nil && !errors.Is(replayErr, recovery.ErrTruncatedTail) {
		return nil, replayErr
	}
	state, err := project(runID, g, events, hash)
	if err != nil {
		return nil, err
	}
	if terminal(state.Status) {
		return state, nil
	}
	// Heal tickets whose open event was lost to a crash, then apply any
	// deadlines that passed while the run was waiting.
	if err := e.republishOpenTickets(runID, state); err != nil {
		return nil, err
	}
	if err := e.expireDueTickets(runID); err != nil {
		return nil, err
	}
	state, err = e.State(runID)
	if err != nil {
		return nil, err
	}
	if terminal(state.Status) {
		return state, nil
	}
	startType := "run_started"
	if resume {
		startType = "run_resumed"
	}
	if _, err := e.journal.Append(runID, startType, "", "", map[string]any{"lease_generation": lease.Generation}); err != nil {
		return nil, err
	}
	state, err = e.State(runID)
	if err != nil {
		return nil, err
	}
	var hadFailure bool
	for _, stepID := range g.Topological() {
		if err := ctx.Err(); err != nil {
			return e.State(runID)
		}
		stepState := state.Steps[stepID]
		if stepState.Status == model.StepSucceeded || stepState.Status == model.StepCompensated || stepState.Status == model.StepManual || stepState.Status == model.StepSkipped {
			continue
		}
		spec, _ := g.Step(stepID)
		ready, blocked := dependencies(state, spec)
		if blocked {
			_, _ = e.journal.Append(runID, "step_skipped", stepID, "", map[string]string{"reason": "dependency did not succeed"})
			state, _ = e.State(runID)
			continue
		}
		if !ready {
			continue
		}
		attemptID := stepState.AttemptID
		if attemptID == "" {
			attemptID, err = randomID(stepID)
			if err != nil {
				return nil, err
			}
			if _, err := e.journal.Append(runID, "step_started", stepID, attemptID, nil); err != nil {
				return nil, err
			}
		} else if stepState.Status == model.StepRunning {
			if record, probeErr := e.executor.Probe(runID, attemptID); probeErr == nil && record.Binding != nil {
				if _, err := e.journal.Append(runID, "effect_reconciled", stepID, attemptID, record.Binding); err != nil {
					return nil, err
				}
				if _, err := e.journal.Append(runID, "step_succeeded", stepID, attemptID, nil); err != nil {
					return nil, err
				}
				state, _ = e.State(runID)
				continue
			}
		}
		binding, execErr := e.executor.Execute(ctx, runID, spec, attemptID)
		if errors.Is(execErr, attempts.ErrInjectedAfterEffect) {
			return e.State(runID)
		}
		if execErr != nil {
			hadFailure = true
			_, _ = e.journal.Append(runID, "step_failed", stepID, attemptID, map[string]string{"error": execErr.Error()})
			state, _ = e.State(runID)
			if _, err := e.journal.Append(runID, "run_compensating", "", "", map[string]string{"failed_step": stepID}); err != nil {
				return nil, err
			}
			for _, compensateID := range compensation.Plan(g, state, stepID) {
				candidate := state.Steps[compensateID]
				if candidate == nil || candidate.Binding == nil {
					continue
				}
				_, _ = e.journal.Append(runID, "compensation_started", compensateID, candidate.AttemptID, nil)
				receipt, compErr := e.compensator.Apply(*candidate.Binding)
				if errors.Is(compErr, compensation.ErrManualResolution) {
					if err := e.openTicket(runID, g, candidate, receipt); err != nil {
						return nil, err
					}
					continue
				}
				if compErr != nil {
					return e.State(runID)
				}
				if receipt.Outcome == "semantic_compensation" && requiresConfirmation(g, compensateID) {
					if err := e.openTicket(runID, g, candidate, receipt); err != nil {
						return nil, err
					}
					continue
				}
				_, _ = e.journal.Append(runID, "compensation_completed", compensateID, candidate.AttemptID, receipt)
			}
			state, _ = e.State(runID)
			continue
		}
		if _, err := e.journal.Append(runID, "effect_applied", stepID, attemptID, binding); err != nil {
			return nil, err
		}
		if _, err := e.journal.Append(runID, "step_succeeded", stepID, attemptID, nil); err != nil {
			return nil, err
		}
		state, _ = e.State(runID)
	}
	state, err = e.State(runID)
	if err != nil {
		return nil, err
	}
	if terminal(state.Status) {
		return state, nil
	}
	// A run with open manual tickets must never declare completion on its own;
	// it waits for the business decision recorded on each ticket.
	open, err := e.tickets.OpenTickets(runID)
	if err != nil {
		return nil, err
	}
	switch {
	case len(open) > 0:
		ids := make([]string, 0, len(open))
		for _, ticket := range open {
			ids = append(ids, ticket.ID)
		}
		_, err = e.journal.Append(runID, "run_awaiting_manual", "", "", map[string]any{"open_tickets": ids})
	case hadFailure || state.FailureStep != "":
		_, err = e.journal.Append(runID, "run_compensated", "", "", nil)
	default:
		_, err = e.journal.Append(runID, "run_completed", "", "", nil)
	}
	if err != nil {
		return nil, err
	}
	return e.State(runID)
}

func dependencies(state *model.RunState, spec model.StepSpec) (ready, blocked bool) {
	for _, dep := range spec.DependsOn {
		status := state.Steps[dep].Status
		switch status {
		case model.StepSucceeded:
			continue
		case model.StepFailed, model.StepCompensated, model.StepManual, model.StepSkipped:
			return false, true
		default:
			return false, false
		}
	}
	return true, false
}

func (e *Engine) State(runID string) (*model.RunState, error) {
	g, hash, err := e.loadGraph(runID)
	if err != nil {
		return nil, err
	}
	events, err := e.journal.Replay(runID)
	if err != nil {
		return nil, err
	}
	return project(runID, g, events, hash)
}

func (e *Engine) Events(runID string) ([]recovery.Event, error)  { return e.journal.Replay(runID) }
func (e *Engine) Bindings(runID string) ([]model.Binding, error) { return e.artifacts.List(runID) }
func (e *Engine) CompensationReceipts(runID string) ([]model.CompensationReceipt, error) {
	return e.compensator.List(runID)
}
func (e *Engine) Tickets(runID string) ([]model.ManualTicket, error) {
	return e.tickets.List(runID)
}

// ConfirmTicket records the business confirmation for one ticket and unblocks
// exactly the nodes that ticket was blocking. The run leaves the manual state
// only when no open tickets remain; a stale version or an expired deadline
// never unblocks anything.
func (e *Engine) ConfirmTicket(runID, ticketID string, version int, by, note string) (*model.RunState, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	ticket, err := e.tickets.Confirm(runID, ticketID, version, by, note)
	if errors.Is(err, tickets.ErrTicketExpired) {
		if aerr := e.appendTicketExpired(runID, ticket); aerr != nil {
			return nil, aerr
		}
		return nil, err
	}
	if err != nil {
		return nil, err
	}
	if _, err := e.journal.Append(runID, "ticket_confirmed", ticket.StepID, ticket.AttemptID, ticketEventData{TicketID: ticket.ID, Version: ticket.Version}); err != nil {
		return nil, err
	}
	state, err := e.State(runID)
	if err != nil {
		return nil, err
	}
	if state.Status != model.RunManual {
		return state, nil
	}
	open, err := e.tickets.OpenTickets(runID)
	if err != nil {
		return nil, err
	}
	if len(open) == 0 {
		if _, err := e.journal.Append(runID, "run_compensated", "", "", nil); err != nil {
			return nil, err
		}
		state, err = e.State(runID)
		if err != nil {
			return nil, err
		}
	}
	return state, nil
}

// RejectTicket records a business rejection. The run moves to an explainable
// terminal state carrying the rejection reason and stays there.
func (e *Engine) RejectTicket(runID, ticketID string, version int, by, reason string) (*model.RunState, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	ticket, err := e.tickets.Reject(runID, ticketID, version, by, reason)
	if errors.Is(err, tickets.ErrTicketExpired) {
		if aerr := e.appendTicketExpired(runID, ticket); aerr != nil {
			return nil, aerr
		}
		return nil, err
	}
	if err != nil {
		return nil, err
	}
	terminalReason := "manual ticket " + ticket.ID + " rejected by " + by + ": " + reason
	if _, err := e.journal.Append(runID, "ticket_rejected", ticket.StepID, ticket.AttemptID, ticketEventData{TicketID: ticket.ID, Version: ticket.Version, Reason: terminalReason}); err != nil {
		return nil, err
	}
	state, err := e.State(runID)
	if err != nil {
		return nil, err
	}
	if state.Status == model.RunManual {
		if _, err := e.journal.Append(runID, "run_failed", "", "", runFailedData{Reason: terminalReason, TicketID: ticket.ID}); err != nil {
			return nil, err
		}
		state, err = e.State(runID)
		if err != nil {
			return nil, err
		}
	}
	return state, nil
}

// ReissueTicket updates a ticket's suggested action, confirmation condition or
// deadline and bumps its version, invalidating every decision issued against
// an older version.
func (e *Engine) ReissueTicket(runID, ticketID, action, condition string, ttl time.Duration) (model.ManualTicket, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	ticket, err := e.tickets.Reissue(runID, ticketID, action, condition, ttl)
	if errors.Is(err, tickets.ErrTicketExpired) {
		if aerr := e.appendTicketExpired(runID, ticket); aerr != nil {
			return model.ManualTicket{}, aerr
		}
		return ticket, err
	}
	if err != nil {
		return model.ManualTicket{}, err
	}
	if _, err := e.journal.Append(runID, "ticket_reissued", ticket.StepID, ticket.AttemptID, ticketEventData{TicketID: ticket.ID, Version: ticket.Version}); err != nil {
		return model.ManualTicket{}, err
	}
	return ticket, nil
}

const defaultTicketTTL = 24 * time.Hour

// openTicket creates the manual ticket for a compensation that must not be
// declared complete automatically and records the ticket_opened event.
func (e *Engine) openTicket(runID string, g *workflow.Graph, candidate *model.StepState, receipt model.CompensationReceipt) error {
	ticket, err := e.tickets.Open(buildTicket(runID, g, candidate, receipt))
	if err != nil {
		return err
	}
	_, err = e.journal.Append(runID, "ticket_opened", candidate.ID, candidate.AttemptID, ticket)
	return err
}

func buildTicket(runID string, g *workflow.Graph, candidate *model.StepState, receipt model.CompensationReceipt) model.ManualTicket {
	binding := candidate.Binding
	action := "inspect the resource, reconcile the foreign changes, and record the accepted end state"
	condition := "a business owner confirms the reconciled state and accepts that automatic compensation stops here"
	if receipt.Outcome == "semantic_compensation" {
		action = "verify that downstream consumers stopped using the synthetic output and acknowledge the invalidation receipt"
		condition = "a business owner confirms the invalidation receipt was applied downstream before the deadline"
	}
	ttl := defaultTicketTTL
	if spec, ok := g.Step(candidate.ID); ok && spec.Confirmation != nil {
		if spec.Confirmation.SuggestedAction != "" {
			action = spec.Confirmation.SuggestedAction
		}
		if spec.Confirmation.ConfirmationCondition != "" {
			condition = spec.Confirmation.ConfirmationCondition
		}
		if spec.Confirmation.TTLSeconds > 0 {
			ttl = time.Duration(spec.Confirmation.TTLSeconds) * time.Second
		}
	}
	ticket := model.ManualTicket{
		ID:        "ticket-" + candidate.AttemptID,
		RunID:     runID,
		StepID:    candidate.ID,
		AttemptID: candidate.AttemptID,
		OriginalEffect: model.EffectSummary{
			Path:               binding.Path,
			Digest:             binding.Digest,
			Size:               binding.Size,
			Mode:               binding.Mode,
			ReceiptOutcome:     receipt.Outcome,
			ReceiptExplanation: receipt.Explanation,
			BeforeHash:         receipt.BeforeHash,
			AfterHash:          receipt.AfterHash,
		},
		SuggestedAction:       action,
		ConfirmationCondition: condition,
		ExpiresAt:             time.Now().UTC().Add(ttl),
	}
	return ticket
}

func requiresConfirmation(g *workflow.Graph, stepID string) bool {
	spec, ok := g.Step(stepID)
	return ok && spec.Confirmation != nil
}

// republishOpenTickets re-appends ticket_opened for tickets whose event was
// lost between the ticket write and the journal append, so a crashed
// compensation pass cannot leave a step stuck in compensating.
func (e *Engine) republishOpenTickets(runID string, state *model.RunState) error {
	if state.Status != model.RunCompensating && state.Status != model.RunManual {
		return nil
	}
	open, err := e.tickets.OpenTickets(runID)
	if err != nil {
		return err
	}
	for _, ticket := range open {
		step := state.Steps[ticket.StepID]
		if step == nil || step.Status == model.StepManual {
			continue
		}
		if _, err := e.journal.Append(runID, "ticket_opened", ticket.StepID, ticket.AttemptID, ticket); err != nil {
			return err
		}
	}
	return nil
}

// expireDueTickets sweeps tickets past their deadline into the expired state.
func (e *Engine) expireDueTickets(runID string) error {
	expired, err := e.tickets.ExpireDue(runID)
	if err != nil {
		return err
	}
	for _, ticket := range expired {
		if err := e.appendTicketExpired(runID, ticket); err != nil {
			return err
		}
	}
	return nil
}

// appendTicketExpired records the expiry of one ticket and, while the run is
// still waiting, moves it to its explainable terminal state.
func (e *Engine) appendTicketExpired(runID string, ticket model.ManualTicket) error {
	reason := "manual ticket " + ticket.ID + " expired before confirmation"
	if _, err := e.journal.Append(runID, "ticket_expired", ticket.StepID, ticket.AttemptID, ticketEventData{TicketID: ticket.ID, Version: ticket.Version, Reason: reason}); err != nil {
		return err
	}
	state, err := e.State(runID)
	if err != nil {
		return err
	}
	if state.Status != model.RunManual {
		return nil
	}
	_, err = e.journal.Append(runID, "run_failed", "", "", runFailedData{Reason: reason, TicketID: ticket.ID})
	return err
}

func (e *Engine) loadGraph(runID string) (*workflow.Graph, string, error) {
	b, err := e.journal.LoadDefinition(runID)
	if errors.Is(err, os.ErrNotExist) {
		return nil, "", ErrRunNotFound
	}
	if err != nil {
		return nil, "", err
	}
	var def model.Definition
	if err := json.Unmarshal(b, &def); err != nil {
		return nil, "", err
	}
	g, err := workflow.Build(def)
	if err != nil {
		return nil, "", err
	}
	_, hash, err := workflow.Snapshot(def)
	if err != nil {
		return nil, "", err
	}
	events, replayErr := e.journal.Replay(runID)
	if replayErr != nil && !errors.Is(replayErr, recovery.ErrTruncatedTail) {
		return nil, "", replayErr
	}
	if len(events) > 0 {
		var data createdData
		if err := json.Unmarshal(events[0].Data, &data); err == nil && data.DefinitionHash != "" && data.DefinitionHash != hash {
			return nil, "", ErrDefinitionDrift
		}
	}
	return g, hash, nil
}

func randomID(prefix string) (string, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s-%d-%s", prefix, time.Now().UTC().UnixMilli(), hex.EncodeToString(b)), nil
}
