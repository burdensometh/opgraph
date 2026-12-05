package scheduler

import (
	"encoding/json"
	"time"

	"opgraph/model"
	"opgraph/recovery"
	"opgraph/workflow"
)

// BuildReceipt projects the hash-chained journal and the durable compensation
// receipts into the final run receipt. Classification is derived from the
// projected step statuses, while CompensationOrder is taken from the order in
// which compensation_completed events were appended (the real redemption
// order, which the planner constrains to reverse dependency order).
func BuildReceipt(runID string, g *workflow.Graph, state *model.RunState, events []recovery.Event, receipts []model.CompensationReceipt) *model.RunReceipt {
	r := &model.RunReceipt{
		RunID:             runID,
		Status:            state.Status,
		FailureStep:       state.FailureStep,
		Retained:          []string{},
		Skipped:           []string{},
		Compensated:       []string{},
		Failed:            []string{},
		Manual:            []string{},
		Pending:           []string{},
		CompensationOrder: []string{},
		Nodes:             []model.NodeReceipt{},
		GeneratedAt:       time.Now().UTC(),
	}

	receiptByAttempt := make(map[string]model.CompensationReceipt, len(receipts))
	receiptByStep := make(map[string]model.CompensationReceipt, len(receipts))
	for _, rc := range receipts {
		receiptByAttempt[rc.AttemptID] = rc
		receiptByStep[rc.StepID] = rc
	}

	completedOrder := make([]string, 0)
	completedSeen := map[string]bool{}
	skipReason := map[string]string{}
	failureError := map[string]string{}
	for _, ev := range events {
		switch ev.Type {
		case "compensation_completed":
			if ev.StepID != "" && !completedSeen[ev.StepID] {
				completedSeen[ev.StepID] = true
				completedOrder = append(completedOrder, ev.StepID)
			}
		case "step_skipped":
			var data struct {
				Reason string `json:"reason"`
			}
			_ = json.Unmarshal(ev.Data, &data)
			if data.Reason != "" {
				skipReason[ev.StepID] = data.Reason
			}
		case "step_failed":
			var data struct {
				Error string `json:"error"`
			}
			_ = json.Unmarshal(ev.Data, &data)
			failureError[ev.StepID] = data.Error
		}
	}

	for _, id := range g.Topological() {
		step := state.Steps[id]
		if step == nil {
			continue
		}
		node := model.NodeReceipt{StepID: id, Status: step.Status, AttemptID: step.AttemptID}
		switch step.Status {
		case model.StepCompensated:
			node.Verdict = model.VerdictCompensated
			r.Compensated = append(r.Compensated, id)
			if rc, ok := receiptByAttempt[step.AttemptID]; ok {
				rcCopy := rc
				node.Compensation = &rcCopy
			} else if rc, ok := receiptByStep[id]; ok {
				rcCopy := rc
				node.Compensation = &rcCopy
			}
		case model.StepManual:
			node.Verdict = model.VerdictManual
			r.Manual = append(r.Manual, id)
			if rc, ok := receiptByStep[id]; ok {
				rcCopy := rc
				node.Compensation = &rcCopy
			}
		case model.StepSkipped:
			node.Verdict = model.VerdictSkipped
			node.Reason = skipReason[id]
			r.Skipped = append(r.Skipped, id)
		case model.StepFailed:
			node.Verdict = model.VerdictFailed
			node.Reason = step.Error
			if node.Reason == "" {
				node.Reason = failureError[id]
			}
			r.Failed = append(r.Failed, id)
		case model.StepSucceeded:
			// A succeeded step outside the failed closure is a retained
			// branch: its artifact and completion status are never touched.
			node.Verdict = model.VerdictRetained
			r.Retained = append(r.Retained, id)
		default:
			node.Verdict = model.VerdictPending
			r.Pending = append(r.Pending, id)
		}
		r.Nodes = append(r.Nodes, node)
	}

	// The journal order is authoritative; append any compensated node whose
	// completion was reconciled from a receipt without a completion event.
	r.CompensationOrder = append(r.CompensationOrder, completedOrder...)
	for _, id := range r.Compensated {
		if !completedSeen[id] {
			r.CompensationOrder = append(r.CompensationOrder, id)
		}
	}
	return r
}

// Receipt returns the final settlement receipt for a run. It is safe to call
// on a run that is still executing: the receipt then reports pending nodes.
func (e *Engine) Receipt(runID string) (*model.RunReceipt, error) {
	state, err := e.State(runID)
	if err != nil {
		return nil, err
	}
	if state.Receipt != nil {
		return state.Receipt, nil
	}
	g, _, err := e.loadGraph(runID)
	if err != nil {
		return nil, err
	}
	events, err := e.journal.Replay(runID)
	if err != nil {
		return nil, err
	}
	receipts, err := e.compensator.List(runID)
	if err != nil {
		return nil, err
	}
	return BuildReceipt(runID, g, state, events, receipts), nil
}

// Settlement is an alias for Receipt, matching the "final settlement receipt"
// vocabulary used by callers that refer to the report as a settlement.
func (e *Engine) Settlement(runID string) (*model.RunReceipt, error) {
	return e.Receipt(runID)
}
