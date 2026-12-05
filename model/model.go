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

// Subgraph failure policies decide which run owns the cleanup. The policy is
// declared on the parent step and must never cause compensation on both sides.
const (
	// SubgraphPolicyInternal lets the child run compensate its own effects; the
	// parent only observes the reduced failure and never touches child resources.
	SubgraphPolicyInternal = "compensate_internal"
	// SubgraphPolicyEscalate forbids child self-compensation. The child run stays
	// failed with its bindings intact and the parent compensates them exactly once.
	SubgraphPolicyEscalate = "escalate"
)

type Operation struct {
	Kind    string `json:"kind"`
	Path    string `json:"path,omitempty"`
	Content string `json:"content,omitempty"`
	// Inputs may carry artifact references of the form "ref:<stepID>.<export>"
	// when the step consumes an export produced by a subgraph step.
	Inputs map[string]string `json:"inputs,omitempty"`
}

type SubgraphExport struct {
	// Name is the export name visible to parent-graph steps.
	Name string `json:"name"`
	// FromStep references a step inside the child definition whose binding is
	// exported to the parent as an artifact reference rather than a copy.
	FromStep string `json:"from_step"`
}

type SubgraphSpec struct {
	Definition    Definition       `json:"definition"`
	Exports       []SubgraphExport `json:"exports,omitempty"`
	FailurePolicy string           `json:"failure_policy,omitempty"`
}

type StepSpec struct {
	ID               string    `json:"id"`
	DependsOn        []string  `json:"depends_on,omitempty"`
	CompensationDeps []string  `json:"compensation_depends_on,omitempty"`
	Operation        Operation `json:"operation"`
	CommitBoundary   bool      `json:"commit_boundary,omitempty"`
	// Subgraph is required for operation kind "subgraph" and forbidden otherwise.
	Subgraph *SubgraphSpec `json:"subgraph,omitempty"`
}

// ArtifactReference points at a binding owned by a child run. The parent keeps
// the reference only; ownership, digest verification and compensation stay with
// the child run.
type ArtifactReference struct {
	Name       string `json:"name"`
	ChildRunID string `json:"child_run_id"`
	StepID     string `json:"step_id"`
	AttemptID  string `json:"attempt_id"`
	Path       string `json:"path"`
	Digest     string `json:"digest"`
}

type SubgraphInstance struct {
	StepID     string `json:"step_id"`
	ChildRunID string `json:"child_run_id"`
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
	ID             string              `json:"id"`
	Status         StepStatus          `json:"status"`
	AttemptID      string              `json:"attempt_id,omitempty"`
	Binding        *Binding            `json:"binding,omitempty"`
	Error          string              `json:"error,omitempty"`
	ChildRunID     string              `json:"child_run_id,omitempty"`
	Exports        []ArtifactReference `json:"exports,omitempty"`
	ResolvedInputs map[string]string   `json:"resolved_inputs,omitempty"`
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
