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

type OutputType string

const (
	OutputString  OutputType = "string"
	OutputInteger OutputType = "integer"
	OutputDigest  OutputType = "digest"
)

type Operation struct {
	Kind    string            `json:"kind"`
	Path    string            `json:"path,omitempty"`
	Content string            `json:"content,omitempty"`
	Inputs  map[string]string `json:"inputs,omitempty"`
}

type OutputSpec struct {
	Name      string     `json:"name"`
	Type      OutputType `json:"type"`
	ValueFrom string     `json:"value_from"`
}

type OutputValue struct {
	Type    OutputType `json:"type"`
	String  string     `json:"string,omitempty"`
	Integer int64      `json:"integer,omitempty"`
}

// OutputRevision is one immutable, revision-numbered set of named outputs
// produced by a successful attempt. Revision numbers follow the attempt
// ordinal, so a retry on the second attempt publishes revision 2 even when
// the first attempt failed before producing any output.
type OutputRevision struct {
	RunID     string                 `json:"run_id"`
	StepID    string                 `json:"step_id"`
	AttemptID string                 `json:"attempt_id"`
	Revision  int                    `json:"revision"`
	Values    map[string]OutputValue `json:"values"`
	Digest    string                 `json:"digest"`
	CreatedAt time.Time              `json:"created_at"`
}

// InputRef pins one interpolated reference to the exact upstream revision
// that was read when the attempt was bound.
type InputRef struct {
	RunID       string     `json:"run_id"`
	StepID      string     `json:"step_id"`
	Output      string     `json:"output"`
	AttemptID   string     `json:"attempt_id"`
	Revision    int        `json:"revision"`
	Type        OutputType `json:"type"`
	ValueDigest string     `json:"value_digest"`
}

// AttemptInput is the frozen input snapshot an attempt actually read.
type AttemptInput struct {
	AttemptID string            `json:"attempt_id"`
	Refs      []InputRef        `json:"refs"`
	Values    map[string]string `json:"values"`
	Operation Operation         `json:"operation"`
	BoundAt   time.Time         `json:"bound_at"`
}

type StepSpec struct {
	ID               string       `json:"id"`
	DependsOn        []string     `json:"depends_on,omitempty"`
	CompensationDeps []string     `json:"compensation_depends_on,omitempty"`
	Operation        Operation    `json:"operation"`
	Outputs          []OutputSpec `json:"outputs,omitempty"`
	// MaxAttempts is the total number of attempts allowed, including the
	// first. Zero or a negative value is treated as 1.
	MaxAttempts    int  `json:"max_attempts,omitempty"`
	CommitBoundary bool `json:"commit_boundary,omitempty"`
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
	ID        string        `json:"id"`
	RunID     string        `json:"run_id"`
	StepID    string        `json:"step_id"`
	Status    StepStatus    `json:"status"`
	Binding   *Binding      `json:"binding,omitempty"`
	Input     *AttemptInput `json:"input,omitempty"`
	Error     string        `json:"error,omitempty"`
	StartedAt time.Time     `json:"started_at"`
	EndedAt   time.Time     `json:"ended_at,omitempty"`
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
	ID        string                  `json:"id"`
	Status    StepStatus              `json:"status"`
	AttemptID string                  `json:"attempt_id,omitempty"`
	Attempts  int                     `json:"attempts"`
	Binding   *Binding                `json:"binding,omitempty"`
	Output    *OutputRevision         `json:"output,omitempty"`
	Inputs    map[string]AttemptInput `json:"inputs,omitempty"`
	Error     string                  `json:"error,omitempty"`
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
