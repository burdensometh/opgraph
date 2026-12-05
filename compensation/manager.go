package compensation

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"opgraph/artifacts"
	"opgraph/model"
	"opgraph/workflow"
)

var ErrManualResolution = errors.New("compensation requires manual resolution")

type Manager struct {
	store *artifacts.Store
	root  string
	mu    sync.Mutex
}

func New(root string, store *artifacts.Store) (*Manager, error) {
	if store == nil {
		return nil, errors.New("artifact store is required")
	}
	receipts := filepath.Join(root, "compensation-receipts")
	if err := os.MkdirAll(receipts, 0o755); err != nil {
		return nil, err
	}
	return &Manager{store: store, root: receipts}, nil
}

// Plan returns only succeeded ancestors of the failed step. Successful independent
// branches remain intact and can be inspected or resumed separately.
func Plan(g *workflow.Graph, state *model.RunState, failedStep string) []string {
	eligible := g.Ancestors(failedStep)
	if current := state.Steps[failedStep]; current != nil && current.Binding != nil {
		eligible[failedStep] = true
	}
	result := make([]string, 0)
	for _, id := range g.ReverseTopological() {
		step := state.Steps[id]
		if eligible[id] && step != nil && step.Binding != nil && (step.Status == model.StepSucceeded || step.Status == model.StepFailed) {
			result = append(result, id)
		}
	}
	return result
}

func (m *Manager) Apply(binding model.Binding) (model.CompensationReceipt, error) {
	return m.ApplyFor(model.NormalizeTenant(binding.TenantID), binding)
}

// ApplyFor compensates a binding only when the acting tenant owns it. The
// ownership check and the idempotent receipt lookup both happen before any
// filesystem effect, so a cross-tenant reference is rejected with
// model.ErrCrossTenant and cannot delete or truncate another tenant's resource.
func (m *Manager) ApplyFor(tenant string, binding model.Binding) (model.CompensationReceipt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tenant = model.NormalizeTenant(tenant)
	binding.TenantID = model.NormalizeTenant(binding.TenantID)
	if err := artifacts.AssertOwned(binding, tenant); err != nil {
		return model.CompensationReceipt{}, err
	}
	if existing, err := m.GetFor(tenant, binding.RunID, binding.AttemptID); err == nil {
		return existing, nil
	}
	receipt := model.CompensationReceipt{TenantID: tenant, RunID: binding.RunID, StepID: binding.StepID, AttemptID: binding.AttemptID, Mode: binding.Mode, BeforeHash: binding.Digest, CreatedAt: time.Now().UTC()}
	switch binding.Mode {
	case model.CompensateDelete:
		if _, _, err := m.store.VerifyCurrent(binding); err != nil {
			receipt.Outcome = "manual_resolution"
			receipt.Explanation = "resource content changed after the step; refusing to delete content no longer owned by this attempt"
			_ = m.save(receipt)
			return receipt, ErrManualResolution
		}
		path, err := m.store.ResolveFor(binding.TenantID, binding.Path)
		if err != nil {
			return receipt, err
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return receipt, err
		}
		receipt.Outcome = "deleted"
		receipt.Explanation = "owned resource matched the recorded digest and was removed"
	case model.CompensateTruncate:
		if _, _, err := m.store.VerifyCurrent(binding); err != nil {
			receipt.Outcome = "manual_resolution"
			receipt.Explanation = "appended resource changed after the step; refusing to truncate later content"
			_ = m.save(receipt)
			return receipt, ErrManualResolution
		}
		path, err := m.store.ResolveFor(binding.TenantID, binding.Path)
		if err != nil {
			return receipt, err
		}
		if err := os.Truncate(path, binding.OriginalSize); err != nil {
			return receipt, err
		}
		if binding.OriginalSize > 0 {
			digest, _, err := artifacts.DigestFile(path)
			if err != nil {
				return receipt, err
			}
			receipt.AfterHash = digest
			if binding.OriginalHash != "" && digest != binding.OriginalHash {
				return receipt, fmt.Errorf("truncate restored unexpected digest")
			}
		}
		receipt.Outcome = "truncated"
		receipt.Explanation = "append was removed and the pre-attempt length was restored"
	case model.CompensateSemantic:
		receipt.Outcome = "semantic_compensation"
		receipt.AfterHash = binding.Digest
		receipt.Explanation = "synthetic output is immutable; this receipt invalidates its business use without pretending to delete it"
	default:
		return receipt, fmt.Errorf("unknown compensation mode %q", binding.Mode)
	}
	if err := m.save(receipt); err != nil {
		return receipt, err
	}
	return receipt, nil
}

func (m *Manager) Get(runID, attemptID string) (model.CompensationReceipt, error) {
	return m.GetFor(model.DefaultTenant, runID, attemptID)
}

func (m *Manager) GetFor(tenant, runID, attemptID string) (model.CompensationReceipt, error) {
	b, err := os.ReadFile(m.pathFor(tenant, runID, attemptID))
	if err != nil {
		return model.CompensationReceipt{}, err
	}
	var receipt model.CompensationReceipt
	if err := json.Unmarshal(b, &receipt); err != nil {
		return model.CompensationReceipt{}, err
	}
	if !model.SameTenant(receipt.TenantID, tenant) {
		return model.CompensationReceipt{}, fmt.Errorf("%w: compensation receipt %s/%s", model.ErrCrossTenant, runID, attemptID)
	}
	return receipt, nil
}

func (m *Manager) List(runID string) ([]model.CompensationReceipt, error) {
	return m.ListTenant(model.DefaultTenant, runID)
}

func (m *Manager) ListTenant(tenant, runID string) ([]model.CompensationReceipt, error) {
	dir := m.dirFor(tenant, runID)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	result := make([]model.CompensationReceipt, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, err
		}
		var receipt model.CompensationReceipt
		if err := json.Unmarshal(b, &receipt); err != nil {
			return nil, err
		}
		if !model.SameTenant(receipt.TenantID, tenant) {
			continue
		}
		result = append(result, receipt)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].CreatedAt.Before(result[j].CreatedAt) })
	return result, nil
}

func (m *Manager) save(receipt model.CompensationReceipt) error {
	b, err := json.MarshalIndent(receipt, "", "  ")
	if err != nil {
		return err
	}
	path := m.pathFor(receipt.TenantID, receipt.RunID, receipt.AttemptID)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".compensation-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	if _, err = tmp.Write(b); err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(name, path)
}

func (m *Manager) path(runID, attemptID string) string {
	return m.pathFor(model.DefaultTenant, runID, attemptID)
}

func (m *Manager) dirFor(tenant, runID string) string {
	t := model.NormalizeTenant(tenant)
	if t == model.DefaultTenant {
		return filepath.Join(m.root, clean(runID))
	}
	return filepath.Join(m.root, "tenants", clean(t), clean(runID))
}

func (m *Manager) pathFor(tenant, runID, attemptID string) string {
	return filepath.Join(m.dirFor(tenant, runID), clean(attemptID)+".json")
}
func clean(v string) string {
	var b strings.Builder
	for _, r := range v {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "_"
	}
	return b.String()
}
