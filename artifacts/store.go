package artifacts

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"opgraph/model"
)

var (
	ErrPathEscape      = errors.New("artifact path escapes resource root")
	ErrArtifactChanged = errors.New("artifact no longer matches the bound digest")
	ErrBindingConflict = errors.New("attempt already has a different artifact binding")
)

type Store struct {
	root      string
	resources string
	bindings  string
	mu        sync.RWMutex
}

func New(root string) (*Store, error) {
	if root == "" {
		return nil, errors.New("artifact root is required")
	}
	s := &Store{root: root, resources: filepath.Join(root, "resources"), bindings: filepath.Join(root, "bindings")}
	for _, dir := range []string{s.resources, s.bindings} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *Store) ResourceRoot() string { return s.resources }

// tenantResourceRoot is the physical root in which a tenant's relative paths
// are resolved. The default tenant keeps the historical shared-looking root
// artifacts/resources; every named tenant gets an isolated sub-tree. Physical
// content may later be deduplicated underneath these roots, but the logical
// namespace and every binding stay tenant-owned.
func (s *Store) tenantResourceRoot(tenant string) string {
	t := model.NormalizeTenant(tenant)
	if t == model.DefaultTenant {
		return s.resources
	}
	return filepath.Join(s.resources, "tenants", safe(t))
}

// tenantBindingsDir is the directory holding a tenant's binding summaries.
func (s *Store) tenantBindingsDir(tenant, runID string) string {
	t := model.NormalizeTenant(tenant)
	if t == model.DefaultTenant {
		return filepath.Join(s.bindings, safe(runID))
	}
	return filepath.Join(s.bindings, "tenants", safe(t), safe(runID))
}

func resolveUnder(base, relative string) (string, error) {
	clean := filepath.Clean(strings.TrimSpace(relative))
	if clean == "." || clean == "" || filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return "", ErrPathEscape
	}
	abs := filepath.Join(base, clean)
	rel, err := filepath.Rel(base, abs)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", ErrPathEscape
	}
	return abs, nil
}

func (s *Store) Resolve(relative string) (string, error) {
	return s.ResolveFor(model.DefaultTenant, relative)
}

// ResolveFor resolves a tenant-relative path inside that tenant's private
// resource namespace. Same relative path in two tenants maps to two distinct
// physical files, so neither reads nor mutates the other's content.
func (s *Store) ResolveFor(tenant, relative string) (string, error) {
	return resolveUnder(s.tenantResourceRoot(tenant), relative)
}

func DigestFile(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

func (s *Store) Register(binding model.Binding) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if binding.RunID == "" || binding.StepID == "" || binding.AttemptID == "" {
		return errors.New("binding identity is incomplete")
	}
	binding.TenantID = model.NormalizeTenant(binding.TenantID)
	if _, err := s.ResolveFor(binding.TenantID, binding.Path); err != nil && binding.Mode != model.CompensateSemantic {
		return err
	}
	path := s.bindingPathFor(binding.TenantID, binding.RunID, binding.AttemptID)
	if current, err := os.ReadFile(path); err == nil {
		var existing model.Binding
		if json.Unmarshal(current, &existing) == nil {
			if existing.Digest == binding.Digest && existing.Path == binding.Path && existing.StepID == binding.StepID && model.SameTenant(existing.TenantID, binding.TenantID) {
				return nil
			}
			return ErrBindingConflict
		}
	}
	b, err := json.MarshalIndent(binding, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(path, b)
}

// AssertOwned rejects a binding whose recorded tenant differs from the acting
// tenant. It is the explicit cross-tenant reference gate used before
// compensation or any other effect driven by an externally supplied binding.
func AssertOwned(binding model.Binding, tenant string) error {
	if !model.SameTenant(binding.TenantID, tenant) {
		return fmt.Errorf("%w: binding %s/%s belongs to tenant %q but caller is %q",
			model.ErrCrossTenant, binding.RunID, binding.AttemptID, model.NormalizeTenant(binding.TenantID), model.NormalizeTenant(tenant))
	}
	return nil
}

func (s *Store) Get(runID, attemptID string) (model.Binding, error) {
	return s.GetFor(model.DefaultTenant, runID, attemptID)
}

func (s *Store) GetFor(tenant, runID, attemptID string) (model.Binding, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, err := os.ReadFile(s.bindingPathFor(tenant, runID, attemptID))
	if err != nil {
		return model.Binding{}, err
	}
	var binding model.Binding
	if err := json.Unmarshal(b, &binding); err != nil {
		return model.Binding{}, err
	}
	if err := AssertOwned(binding, tenant); err != nil {
		return model.Binding{}, err
	}
	return binding, nil
}

func (s *Store) List(runID string) ([]model.Binding, error) {
	return s.ListTenant(model.DefaultTenant, runID)
}

// ListTenant returns only the bindings owned by the given tenant and run.
// Bindings of another tenant with the same run id live in a different
// directory and are never visible here.
func (s *Store) ListTenant(tenant, runID string) ([]model.Binding, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	dir := s.tenantBindingsDir(tenant, runID)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	result := make([]model.Binding, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, err
		}
		var binding model.Binding
		if err := json.Unmarshal(b, &binding); err != nil {
			return nil, err
		}
		if !model.SameTenant(binding.TenantID, tenant) {
			// A record outside its expected scope is a boundary violation;
			// never surface it to the caller.
			continue
		}
		result = append(result, binding)
	}
	sort.Slice(result, func(i, k int) bool {
		if result[i].StepID == result[k].StepID {
			return result[i].AttemptID < result[k].AttemptID
		}
		return result[i].StepID < result[k].StepID
	})
	return result, nil
}

func (s *Store) VerifyCurrent(binding model.Binding) (string, int64, error) {
	if binding.Mode == model.CompensateSemantic {
		return binding.Digest, binding.Size, nil
	}
	abs, err := s.ResolveFor(binding.TenantID, binding.Path)
	if err != nil {
		return "", 0, err
	}
	digest, size, err := DigestFile(abs)
	if err != nil {
		return "", 0, err
	}
	if digest != binding.Digest || size != binding.Size {
		return digest, size, ErrArtifactChanged
	}
	return digest, size, nil
}

func (s *Store) RemoveBinding(runID, attemptID string) error {
	return s.RemoveBindingFor(model.DefaultTenant, runID, attemptID)
}

func (s *Store) RemoveBindingFor(tenant, runID, attemptID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := os.Remove(s.bindingPathFor(tenant, runID, attemptID))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (s *Store) bindingPath(runID, attemptID string) string {
	return s.bindingPathFor(model.DefaultTenant, runID, attemptID)
}

func (s *Store) bindingPathFor(tenant, runID, attemptID string) string {
	return filepath.Join(s.tenantBindingsDir(tenant, runID), safe(attemptID)+".json")
}

func safe(v string) string {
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

func writeAtomic(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".binding-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	if _, err = tmp.Write(data); err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return fmt.Errorf("publish binding: %w", err)
	}
	return nil
}
