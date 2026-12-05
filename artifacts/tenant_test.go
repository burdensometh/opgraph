package artifacts_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"opgraph/artifacts"
	"opgraph/model"
)

func TestOG19TenantPathsAndBindingsAreIsolated(t *testing.T) {
	store, err := artifacts.New(filepath.Join(t.TempDir(), "artifacts"))
	if err != nil {
		t.Fatal(err)
	}
	// Same relative path in two tenants resolves to distinct physical files.
	pa, err := store.ResolveFor("tenant-a", "release/same.txt")
	if err != nil {
		t.Fatal(err)
	}
	pb, err := store.ResolveFor("tenant-b", "release/same.txt")
	if err != nil {
		t.Fatal(err)
	}
	if pa == pb {
		t.Fatalf("tenant paths collide: %s", pa)
	}
	if err := os.MkdirAll(filepath.Dir(pa), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pa, []byte("content-a"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(pb), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pb, []byte("content-b"), 0o644); err != nil {
		t.Fatal(err)
	}
	da, sa, err := artifacts.DigestFile(pa)
	if err != nil {
		t.Fatal(err)
	}
	db, sb, err := artifacts.DigestFile(pb)
	if err != nil {
		t.Fatal(err)
	}
	ba := model.Binding{TenantID: "tenant-a", RunID: "shared", StepID: "s", AttemptID: "att-1", Path: "release/same.txt", Digest: da, Size: sa, Mode: model.CompensateDelete, CreatedAt: time.Now()}
	bb := model.Binding{TenantID: "tenant-b", RunID: "shared", StepID: "s", AttemptID: "att-1", Path: "release/same.txt", Digest: db, Size: sb, Mode: model.CompensateDelete, CreatedAt: time.Now()}
	if err := store.Register(ba); err != nil {
		t.Fatal(err)
	}
	if err := store.Register(bb); err != nil {
		t.Fatal(err)
	}
	// Listing is tenant-scoped even with identical run + attempt ids.
	listA, err := store.ListTenant("tenant-a", "shared")
	if err != nil || len(listA) != 1 || listA[0].Digest != da {
		t.Fatalf("listA=%+v err=%v", listA, err)
	}
	listB, err := store.ListTenant("tenant-b", "shared")
	if err != nil || len(listB) != 1 || listB[0].Digest != db {
		t.Fatalf("listB=%+v err=%v", listB, err)
	}
	// The colliding run/attempt key resolves to each tenant's OWN record.
	gotB, err := store.GetFor("tenant-b", "shared", "att-1")
	if err != nil {
		t.Fatalf("tenant-b get own binding: %v", err)
	}
	if gotB.Digest != db || gotB.TenantID != "tenant-b" {
		t.Fatalf("tenant-b resolved tenant-a's binding: %+v", gotB)
	}
	gotA, err := store.GetFor("tenant-a", "shared", "att-1")
	if err != nil || gotA.Digest != da {
		t.Fatalf("tenant-a binding wrong: %+v err=%v", gotA, err)
	}
	// Explicit ownership assertion is the cross-tenant reference gate.
	if err := artifacts.AssertOwned(ba, "tenant-b"); !errors.Is(err, model.ErrCrossTenant) {
		t.Fatalf("expected ErrCrossTenant, got %v", err)
	}
	if err := artifacts.AssertOwned(ba, "tenant-a"); err != nil {
		t.Fatalf("own tenant rejected: %v", err)
	}
	// Path traversal is still rejected inside a tenant scope.
	if _, err := store.ResolveFor("tenant-a", "../../etc/passwd"); !errors.Is(err, artifacts.ErrPathEscape) {
		t.Fatalf("traversal not rejected: %v", err)
	}
}
