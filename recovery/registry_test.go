package recovery

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestRegistryPublishesVersionsAndRejectsConflictingPayloads(t *testing.T) {
	r, err := NewDefinitionRegistry(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Publish("demo", 1, []byte(`{"id":"demo","version":1}`)); err != nil {
		t.Fatal(err)
	}
	// Re-publishing the identical snapshot is idempotent.
	if err := r.Publish("demo", 1, []byte(`{"id":"demo","version":1}`)); err != nil {
		t.Fatalf("identical republish should be idempotent: %v", err)
	}
	// A different payload under the same version is rejected.
	if err := r.Publish("demo", 1, []byte(`{"id":"demo","version":1,"steps":[]}`)); !errors.Is(err, ErrDefinitionVersionExists) {
		t.Fatalf("expected ErrDefinitionVersionExists, got %v", err)
	}
	if err := r.Publish("demo", 2, []byte(`{"id":"demo","version":2}`)); err != nil {
		t.Fatal(err)
	}
	versions, err := r.Versions("demo")
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 2 || versions[0] != 1 || versions[1] != 2 {
		t.Fatalf("versions=%v", versions)
	}
	latest, err := r.LatestVersion("demo")
	if err != nil || latest != 2 {
		t.Fatalf("latest=%d err=%v", latest, err)
	}
	b, err := r.Load("demo", 2)
	if err != nil || string(b) != `{"id":"demo","version":2}` {
		t.Fatalf("load=%s err=%v", b, err)
	}
	if _, err := r.Load("demo", 9); !errors.Is(err, ErrDefinitionVersionMissing) {
		t.Fatalf("expected missing version error, got %v", err)
	}
	indexed, err := r.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(indexed) != 1 || indexed[0].ID != "demo" {
		t.Fatalf("registry list=%v", indexed)
	}
}

func TestJournalVersionedSnapshotsKeepBaselineImmutable(t *testing.T) {
	j, err := NewJournal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := j.SaveDefinition("r1", []byte(`{"version":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := j.SaveDefinitionVersion("r1", 2, []byte(`{"version":2}`)); err != nil {
		t.Fatal(err)
	}
	if err := j.SaveDefinitionVersion("r1", 3, []byte(`{"version":3}`)); err != nil {
		t.Fatal(err)
	}
	base, err := j.LoadDefinition("r1")
	if err != nil || string(base) != `{"version":1}` {
		t.Fatalf("baseline mutated: %s %v", base, err)
	}
	v2, err := j.LoadDefinitionVersion("r1", 2)
	if err != nil || string(v2) != `{"version":2}` {
		t.Fatalf("v2=%s err=%v", v2, err)
	}
	versions, err := j.DefinitionVersions("r1")
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 2 || versions[0] != 2 || versions[1] != 3 {
		t.Fatalf("versions=%v", versions)
	}
	// Baseline path is separate from versioned paths on disk.
	if _, err := os.Stat(filepath.Join(j.RunDir("r1"), "definition.json")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(j.RunDir("r1"), "definition.v2.json")); err != nil {
		t.Fatal(err)
	}
}
