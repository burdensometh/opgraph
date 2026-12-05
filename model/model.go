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

// RevisionMap is the explicit, user-supplied mapping between two revisions of
// the same definition. Steps maps old step IDs to the step IDs that replaced
// them in the new revision; steps absent from the map keep their identity when
// the ID still exists in the new revision.
type RevisionMap struct {
	FromVersion int               `json:"from_version"`
	ToVersion   int               `json:"to_version"`
	Steps       map[string]string `json:"steps,omitempty"`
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
	ID                string                `json:"id"`
	DefinitionID      string                `json:"definition_id"`
	DefinitionVersion int                   `json:"definition_version"`
	DefinitionHash    string                `json:"definition_hash"`
	Status            RunStatus             `json:"status"`
	Steps             map[string]*StepState `json:"steps"`
	FailureStep       string                `json:"failure_step,omitempty"`
	CreatedAt         time.Time             `json:"created_at"`
	UpdatedAt         time.Time             `json:"updated_at"`
}
