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
	manager, err := New(filepath.Join(root, "comp"), store)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := manager.Apply(binding)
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

func TestSemanticCompensationIsIdempotent(t *testing.T) {
	root := t.TempDir()
	store, _ := artifacts.New(filepath.Join(root, "artifacts"))
	manager, _ := New(filepath.Join(root, "comp"), store)
	binding := model.Binding{RunID: "r", StepID: "s", AttemptID: "a", Path: "synthetic://s", Digest: "abc", Size: 3, Mode: model.CompensateSemantic, CreatedAt: time.Now()}
	first, err := manager.Apply(binding)
	if err != nil {
		t.Fatal(err)
	}
	second, err := manager.Apply(binding)
	if err != nil {
		t.Fatal(err)
	}
	if first.CreatedAt != second.CreatedAt || second.Outcome != "semantic_compensation" {
		t.Fatalf("receipts differ: %#v %#v", first, second)
	}
}
