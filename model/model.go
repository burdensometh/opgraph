package model

import "time"

type RunStatus string

const (
	RunPending      RunStatus = "pending"
	RunRunning      RunStatus = "running"
	RunCompensating RunStatus = "compensating"
	RunCompleted    RunStatus = "completed"
	RunCompensated  RunStatus = "compensated"
	RunManual       RunStatus = "manual_resolution"
	RunFailed       RunStatus = "failed"
)

type StepStatus string

const (
	StepPending      StepStatus = "pending"
	StepRunning      StepStatus = "running"
	StepSucceeded    StepStatus = "succeeded"
	StepFailed       StepStatus = "failed"
	StepCompensating StepStatus = "compensating"
	StepCompensated  StepStatus = "compensated"
	StepManual       StepStatus = "manual_resolution"
	StepSkipped      StepStatus = "skipped"
)

type CompensationMode string

const (
	CompensateDelete   CompensationMode = "delete_if_unchanged"
	CompensateTruncate CompensationMode = "truncate_if_unchanged"
	CompensateSemantic CompensationMode = "semantic_receipt"
)

type TicketStatus string

const (
	TicketOpen      TicketStatus = "open"
	TicketConfirmed TicketStatus = "confirmed"
	TicketRejected  TicketStatus = "rejected"
	TicketExpired   TicketStatus = "expired"
)

// ConfirmationPolicy marks a step whose semantic compensation must wait for a
// business confirmation instead of completing automatically. Empty fields fall
// back to system defaults when the ticket is opened.
type ConfirmationPolicy struct {
	SuggestedAction       string `json:"suggested_action,omitempty"`
	ConfirmationCondition string `json:"confirmation_condition,omitempty"`
	TTLSeconds            int64  `json:"ttl_seconds,omitempty"`
}

// EffectSummary captures the original effect a manual ticket refers to, so the
// business operator can judge the remediation without replaying the journal.
type EffectSummary struct {
	Path               string           `json:"path"`
	Digest             string           `json:"digest"`
	Size               int64            `json:"size"`
	Mode               CompensationMode `json:"mode"`
	ReceiptOutcome     string           `json:"receipt_outcome"`
	ReceiptExplanation string           `json:"receipt_explanation"`
	BeforeHash         string           `json:"before_hash,omitempty"`
	AfterHash          string           `json:"after_hash,omitempty"`
}

// ManualTicket blocks a run until a business operator confirms the remediation
// of a compensation that cannot be declared complete automatically.
type ManualTicket struct {
	ID                    string        `json:"id"`
	RunID                 string        `json:"run_id"`
	StepID                string        `json:"step_id"`
	AttemptID             string        `json:"attempt_id"`
	Version               int           `json:"version"`
	Status                TicketStatus  `json:"status"`
	OriginalEffect        EffectSummary `json:"original_effect"`
	SuggestedAction       string        `json:"suggested_action"`
	ConfirmationCondition string        `json:"confirmation_condition"`
	CreatedAt             time.Time     `json:"created_at"`
	ExpiresAt             time.Time     `json:"expires_at"`
	ResolvedBy            string        `json:"resolved_by,omitempty"`
	ResolutionNote        string        `json:"resolution_note,omitempty"`
	ResolvedAt            time.Time     `json:"resolved_at,omitempty"`
}

type Operation struct {
	Kind    string            `json:"kind"`
	Path    string            `json:"path,omitempty"`
	Content string            `json:"content,omitempty"`
	Inputs  map[string]string `json:"inputs,omitempty"`
}

type StepSpec struct {
	ID               string              `json:"id"`
	DependsOn        []string            `json:"depends_on,omitempty"`
	CompensationDeps []string            `json:"compensation_depends_on,omitempty"`
	Operation        Operation           `json:"operation"`
	CommitBoundary   bool                `json:"commit_boundary,omitempty"`
	Confirmation     *ConfirmationPolicy `json:"confirmation,omitempty"`
}

type Definition struct {
	ID      string     `json:"id"`
	Version int        `json:"version"`
	Steps   []StepSpec `json:"steps"`
}

type Binding struct {
	RunID        string           `json:"run_id"`
	StepID       string           `json:"step_id"`
	AttemptID    string           `json:"attempt_id"`
	Path         string           `json:"path"`
	Digest       string           `json:"digest"`
	Size         int64            `json:"size"`
	OriginalSize int64            `json:"original_size,omitempty"`
	OriginalHash string           `json:"original_hash,omitempty"`
	Mode         CompensationMode `json:"mode"`
	CreatedAt    time.Time        `json:"created_at"`
}

type AttemptRecord struct {
	ID        string     `json:"id"`
	RunID     string     `json:"run_id"`
	StepID    string     `json:"step_id"`
	Status    StepStatus `json:"status"`
	Binding   *Binding   `json:"binding,omitempty"`
	Error     string     `json:"error,omitempty"`
	StartedAt time.Time  `json:"started_at"`
	EndedAt   time.Time  `json:"ended_at,omitempty"`
}

type CompensationReceipt struct {
	RunID       string           `json:"run_id"`
	StepID      string           `json:"step_id"`
	AttemptID   string           `json:"attempt_id"`
	Mode        CompensationMode `json:"mode"`
	Outcome     string           `json:"outcome"`
	Explanation string           `json:"explanation"`
	BeforeHash  string           `json:"before_hash,omitempty"`
	AfterHash   string           `json:"after_hash,omitempty"`
	CreatedAt   time.Time        `json:"created_at"`
}

type StepState struct {
	ID        string     `json:"id"`
	Status    StepStatus `json:"status"`
	AttemptID string     `json:"attempt_id,omitempty"`
	Binding   *Binding   `json:"binding,omitempty"`
	Error     string     `json:"error,omitempty"`
}

type RunState struct {
	ID             string                `json:"id"`
	DefinitionID   string                `json:"definition_id"`
	DefinitionHash string                `json:"definition_hash"`
	Status         RunStatus             `json:"status"`
	Steps          map[string]*StepState `json:"steps"`
	FailureStep    string                `json:"failure_step,omitempty"`
	TerminalReason string                `json:"terminal_reason,omitempty"`
	CreatedAt      time.Time             `json:"created_at"`
	UpdatedAt      time.Time             `json:"updated_at"`
}
