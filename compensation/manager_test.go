package compensation

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"opgraph/artifacts"
	"opgraph/model"
)

// testFenceValidator accepts a fixed valid fence and rejects anything else.
type testFenceValidator struct {
	valid Fence
}

func (v testFenceValidator) Validate(runID string, fence Fence) error {
	if fence.Generation == v.valid.Generation && fence.Owner == v.valid.Owner {
		return nil
	}
	return errors.New("stale test fence")
}

func newTestManager(t *testing.T, root string, store *artifacts.Store) (*Manager, Fence) {
	t.Helper()
	fence := Fence{Generation: 7, Owner: "worker-test"}
	manager, err := New(root, store, testFenceValidator{valid: fence})
	if err != nil {
		t.Fatal(err)
	}
	return manager, fence
}

func TestChangedArtifactRequiresManualResolution(t *testing.T) {
	root := t.TempDir()
	store, err := artifacts.New(filepath.Join(root, "artifacts"))
	if err != nil {
		t.Fatal(err)
	}
	path, _ := store.Resolve("owned.txt")
	if err := os.WriteFile(path, []byte("initial"), 0o644); err != nil {
		t.Fatal(err)
	}
	digest, size, _ := artifacts.DigestFile(path)
	binding := model.Binding{RunID: "r", StepID: "s", AttemptID: "a", Path: "owned.txt", Digest: digest, Size: size, Mode: model.CompensateDelete, CreatedAt: time.Now()}
	if err := store.Register(binding); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("changed later"), 0o644); err != nil {
		t.Fatal(err)
	}
	manager, fence := newTestManager(t, filepath.Join(root, "comp"), store)
	receipt, err := manager.Apply(binding, fence)
	if !errors.Is(err, ErrManualResolution) {
		t.Fatalf("got %v", err)
	}
	if receipt.Outcome != "manual_resolution" {
		t.Fatalf("outcome=%s", receipt.Outcome)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "changed later" {
		t.Fatalf("resource was deleted: %q %v", got, err)
	}
}

func TestStaleFenceCannotCompensate(t *testing.T) {
	root := t.TempDir()
	store, _ := artifacts.New(filepath.Join(root, "artifacts"))
	manager, _ := newTestManager(t, filepath.Join(root, "comp"), store)
	binding := model.Binding{RunID: "r", StepID: "s", AttemptID: "a", Path: "owned.txt", Digest: "abc", Size: 3, Mode: model.CompensateDelete, CreatedAt: time.Now()}
	stale := Fence{Generation: 6, Owner: "worker-old"}
	if _, err := manager.Apply(binding, stale); err == nil {
		t.Fatal("expected stale fence to be rejected")
	}
	if _, err := manager.Apply(binding, Fence{}); err == nil {
		t.Fatal("expected zero fence to be rejected")
	}
}

func TestSemanticCompensationIsIdempotent(t *testing.T) {
	root := t.TempDir()
	store, _ := artifacts.New(filepath.Join(root, "artifacts"))
	manager, fence := newTestManager(t, filepath.Join(root, "comp"), store)
	binding := model.Binding{RunID: "r", StepID: "s", AttemptID: "a", Path: "synthetic://s", Digest: "abc", Size: 3, Mode: model.CompensateSemantic, CreatedAt: time.Now()}
	first, err := manager.Apply(binding, fence)
	if err != nil {
		t.Fatal(err)
	}
	if first.LeaseGeneration != fence.Generation {
		t.Fatalf("receipt not stamped with fence generation: %#v", first)
	}
	second, err := manager.Apply(binding, fence)
	if err != nil {
		t.Fatal(err)
	}
	if first.CreatedAt != second.CreatedAt || second.Outcome != "semantic_compensation" {
		t.Fatalf("receipts differ: %#v %#v", first, second)
	}
}
