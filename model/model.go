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
	// LeaseGeneration and LeaseOwner record the fence under which the external
	// effect was performed, proving the effect came from a valid lease holder.
	LeaseGeneration uint64    `json:"lease_generation"`
	LeaseOwner      string    `json:"lease_owner,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
}

type AttemptRecord struct {
	ID      string     `json:"id"`
	RunID   string     `json:"run_id"`
	StepID  string     `json:"step_id"`
	Status  StepStatus `json:"status"`
	Binding *Binding   `json:"binding,omitempty"`
	Error   string     `json:"error,omitempty"`
	// LeaseGeneration/LeaseOwner stamp the attempt receipt with the fence that
	// opened it, so recovery can attribute the persisted effect to a generation.
	LeaseGeneration uint64    `json:"lease_generation"`
	LeaseOwner      string    `json:"lease_owner,omitempty"`
	StartedAt       time.Time `json:"started_at"`
	EndedAt         time.Time `json:"ended_at,omitempty"`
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
	// LeaseGeneration/LeaseOwner prove the compensating effect came from the
	// current holder rather than a superseded one.
	LeaseGeneration uint64    `json:"lease_generation"`
	LeaseOwner      string    `json:"lease_owner,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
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
