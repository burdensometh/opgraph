package recovery

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

var (
	ErrDefinitionVersionExists  = errors.New("definition id and version already published")
	ErrDefinitionVersionMissing = errors.New("definition version is not published")
)

// DefinitionRegistry stores every published revision of every definition. New
// runs pick up the newest revision; existing runs keep their own immutable
// snapshot and trace back into this registry.
type DefinitionRegistry struct {
	root string
}

type registryIndex struct {
	ID       string `json:"id"`
	Versions []int  `json:"versions"`
}

func NewDefinitionRegistry(root string) (*DefinitionRegistry, error) {
	if root == "" {
		return nil, errors.New("registry root is required")
	}
	if err := os.MkdirAll(filepath.Join(root, "definitions"), 0o755); err != nil {
		return nil, err
	}
	return &DefinitionRegistry{root: filepath.Join(root, "definitions")}, nil
}

// Publish stores a revision snapshot. Re-publishing the exact same revision is
// idempotent; a different payload under the same id/version is rejected.
func (r *DefinitionRegistry) Publish(definitionID string, version int, snapshot []byte) error {
	if definitionID == "" || version <= 0 {
		return errors.New("definition id and a positive version are required")
	}
	dir := r.definitionDir(definitionID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	path := r.snapshotPath(definitionID, version)
	if existing, err := os.ReadFile(path); err == nil {
		if string(existing) != string(snapshot) {
			return fmt.Errorf("%w: %s v%d", ErrDefinitionVersionExists, definitionID, version)
		}
		return nil
	}
	if err := writeAtomic(path, snapshot, 0o644); err != nil {
		return err
	}
	return r.addToIndex(definitionID, version)
}

func (r *DefinitionRegistry) Load(definitionID string, version int) ([]byte, error) {
	b, err := os.ReadFile(r.snapshotPath(definitionID, version))
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("%w: %s v%d", ErrDefinitionVersionMissing, definitionID, version)
	}
	return b, err
}

func (r *DefinitionRegistry) LatestVersion(definitionID string) (int, error) {
	versions, err := r.Versions(definitionID)
	if err != nil {
		return 0, err
	}
	if len(versions) == 0 {
		return 0, fmt.Errorf("%w: %s", ErrDefinitionVersionMissing, definitionID)
	}
	return versions[len(versions)-1], nil
}

func (r *DefinitionRegistry) Versions(definitionID string) ([]int, error) {
	b, err := os.ReadFile(r.indexPath(definitionID))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var idx registryIndex
	if err := json.Unmarshal(b, &idx); err != nil {
		return nil, err
	}
	return append([]int(nil), idx.Versions...), nil
}

func (r *DefinitionRegistry) List() ([]registryIndex, error) {
	entries, err := os.ReadDir(r.root)
	if err != nil {
		return nil, err
	}
	result := make([]registryIndex, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		b, err := os.ReadFile(filepath.Join(r.root, entry.Name(), "index.json"))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		var idx registryIndex
		if err := json.Unmarshal(b, &idx); err != nil {
			return nil, err
		}
		result = append(result, idx)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result, nil
}

func (r *DefinitionRegistry) addToIndex(definitionID string, version int) error {
	idx := registryIndex{ID: definitionID}
	if b, err := os.ReadFile(r.indexPath(definitionID)); err == nil {
		if err := json.Unmarshal(b, &idx); err != nil {
			return err
		}
	}
	for _, v := range idx.Versions {
		if v == version {
			return nil
		}
	}
	idx.Versions = append(idx.Versions, version)
	sort.Ints(idx.Versions)
	b, err := json.MarshalIndent(idx, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(r.indexPath(definitionID), b, 0o644)
}

func (r *DefinitionRegistry) definitionDir(definitionID string) string {
	return filepath.Join(r.root, safeName(definitionID))
}

func (r *DefinitionRegistry) indexPath(definitionID string) string {
	return filepath.Join(r.definitionDir(definitionID), "index.json")
}

func (r *DefinitionRegistry) snapshotPath(definitionID string, version int) string {
	return filepath.Join(r.definitionDir(definitionID), fmt.Sprintf("v%d.json", version))
}
