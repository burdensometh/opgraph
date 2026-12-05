package model

import "time"

// Receipt verdicts classify every node of a settled run in the final receipt.
// The three primary buckets required by the failure protocol are retained,
// skipped and compensated; failed and manual-resolution nodes are reported
// separately so the failure chain is never silently folded into "skipped".
const (
	VerdictRetained    = "retained"
	VerdictSkipped     = "skipped"
	VerdictCompensated = "compensated"
	VerdictFailed      = "failed"
	VerdictManual      = "manual_resolution"
	VerdictPending     = "pending"
)

// NodeReceipt is the per-node line of a RunReceipt.
type NodeReceipt struct {
	StepID       string               `json:"step_id"`
	Verdict      string               `json:"verdict"`
	Status       StepStatus           `json:"status"`
	AttemptID    string               `json:"attempt_id,omitempty"`
	Reason       string               `json:"reason,omitempty"`
	Compensation *CompensationReceipt `json:"compensation,omitempty"`
}

// RunReceipt is the final settlement receipt for a run. It distinguishes the
// nodes whose effects were retained (independent successful branches), the
// nodes that were skipped because a dependency failed, and the nodes whose
// effects were compensated in reverse dependency order.
type RunReceipt struct {
	RunID       string    `json:"run_id"`
	Status      RunStatus `json:"status"`
	FailureStep string    `json:"failure_step,omitempty"`

	// Retained lists steps that succeeded and whose effects were untouched by
	// the failure rollback (typically dependency-free parallel branches).
	Retained []string `json:"retained"`
	// Skipped lists steps that never ran because a dependency did not succeed.
	Skipped []string `json:"skipped"`
	// Compensated lists steps on the failed chain whose effects were rolled
	// back (physical delete/truncate or semantic invalidation).
	Compensated []string `json:"compensated"`
	// Failed lists the failure origin nodes.
	Failed []string `json:"failed"`
	// Manual lists nodes whose compensation required manual resolution.
	Manual []string `json:"manual_resolution,omitempty"`
	// Pending lists nodes that had not reached a terminal state when the
	// receipt was built (a run still in progress or interrupted).
	Pending []string `json:"pending,omitempty"`

	// CompensationOrder is the actual order in which compensations were
	// redeemed; it satisfies reverse dependency order.
	CompensationOrder []string      `json:"compensation_order"`
	Nodes             []NodeReceipt `json:"nodes"`
	GeneratedAt       time.Time     `json:"generated_at"`
}

// Bucket returns the step ids carrying the given verdict.
func (r *RunReceipt) Bucket(verdict string) []string {
	switch verdict {
	case VerdictRetained:
		return r.Retained
	case VerdictSkipped:
		return r.Skipped
	case VerdictCompensated:
		return r.Compensated
	case VerdictFailed:
		return r.Failed
	case VerdictManual:
		return r.Manual
	case VerdictPending:
		return r.Pending
	}
	return nil
}
