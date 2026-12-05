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

type Operation struct {
	Kind    string            `json:"kind"`
	Path    string            `json:"path,omitempty"`
	Content string            `json:"content,omitempty"`
	Inputs  map[string]string `json:"inputs,omitempty"`
}

type StepSpec struct {
	ID               string    `json:"id"`
	DependsOn        []string  `json:"depends_on,omitempty"`
	CompensationDeps []string  `json:"compensation_depends_on,omitempty"`
	Operation        Operation `json:"operation"`
	CommitBoundary   bool      `json:"commit_boundary,omitempty"`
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

type AttemptPhase string

const (
	// PhaseIntent is persisted before the physical effect, so recovery can
	// recognise a dangling effect by its stable attempt identity even when
	// the process died between the effect and the completed receipt.
	PhaseIntent    AttemptPhase = "intent"
	PhaseCompleted AttemptPhase = "completed"
	PhaseFailed    AttemptPhase = "failed"
)

// AttemptPreSnapshot captures the state of a mutable resource immediately
// before an append-style effect, enabling recovery to detect a foreign or
// partial write instead of blindly repeating the append.
type AttemptPreSnapshot struct {
	Existed bool   `json:"existed"`
	Size    int64  `json:"size"`
	Hash    string `json:"hash,omitempty"`
}

// AttemptRecord is the durable, stable-identity receipt for one attempt.
// A record moves intent -> completed (or intent -> failed); the attempt ID
// never changes across a recovery takeover.
type AttemptRecord struct {
	ID          string              `json:"id"`
	RunID       string              `json:"run_id"`
	StepID      string              `json:"step_id"`
	Phase       AttemptPhase        `json:"phase"`
	Status      StepStatus          `json:"status"`
	OpKind      string              `json:"op_kind,omitempty"`
	OpPath      string              `json:"op_path,omitempty"`
	Fingerprint string              `json:"fingerprint,omitempty"`
	PreSnapshot *AttemptPreSnapshot `json:"pre_snapshot,omitempty"`
	Binding     *Binding            `json:"binding,omitempty"`
	Error       string              `json:"error,omitempty"`
	StartedAt   time.Time           `json:"started_at"`
	EndedAt     time.Time           `json:"ended_at,omitempty"`
}

// RecoveryNote records how a recovery pass adjudicated an attempt. It is
// embedded in journal events so the original attempt and its recovery outcome
// stay linked by durable, independently inspectable evidence.
type RecoveryNote struct {
	AttemptID       string `json:"attempt_id"`
	Outcome         string `json:"outcome"`
	Reason          string `json:"reason,omitempty"`
	ReplacedAttempt string `json:"replaced_attempt,omitempty"`
	RecordedAt      string `json:"recorded_at,omitempty"`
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
	CreatedAt      time.Time             `json:"created_at"`
	UpdatedAt      time.Time             `json:"updated_at"`
}
