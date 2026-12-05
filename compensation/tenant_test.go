package compensation_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"opgraph/artifacts"
	"opgraph/compensation"
	"opgraph/model"
)

// A cross-tenant compensation call must be rejected before any filesystem
// effect: the foreign resource survives and no receipt is written in the
// caller's scope.
func TestOG19ApplyForRejectsForeignTenantBeforeEffect(t *testing.T) {
	root := t.TempDir()
	store, err := artifacts.New(filepath.Join(root, "artifacts"))
	if err != nil {
		t.Fatal(err)
	}
	// Tenant-a owns a file at a logical path that tenant-b also uses.
	pathA, err := store.ResolveFor("tenant-a", "shared.txt")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(pathA), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pathA, []byte("tenant-a-secret"), 0o644); err != nil {
		t.Fatal(err)
	}
	digest, size, _ := artifacts.DigestFile(pathA)
	bindingA := model.Binding{
		TenantID: "tenant-a", RunID: "shared", StepID: "write", AttemptID: "att-a",
		Path: "shared.txt", Digest: digest, Size: size, Mode: model.CompensateDelete, CreatedAt: time.Now(),
	}
	if err := store.Register(bindingA); err != nil {
		t.Fatal(err)
	}
	manager, err := compensation.New(filepath.Join(root, "comp"), store)
	if err != nil {
		t.Fatal(err)
	}

	// Tenant-b tries to compensate tenant-a's binding (e.g. replayed /
	// referenced attempt id). The gate must fire before Remove.
	if _, err := manager.ApplyFor("tenant-b", bindingA); !errors.Is(err, model.ErrCrossTenant) {
		t.Fatalf("expected ErrCrossTenant, got %v", err)
	}
	if got, err := os.ReadFile(pathA); err != nil || string(got) != "tenant-a-secret" {
		t.Fatalf("foreign compensation had an effect: content=%q err=%v", got, err)
	}
	if receipts, err := manager.ListTenant("tenant-b", "shared"); err != nil || len(receipts) != 0 {
		t.Fatalf("tenant-b receipts=%d err=%v", len(receipts), err)
	}
	if receipts, _ := manager.ListTenant("tenant-a", "shared"); len(receipts) != 0 {
		t.Fatalf("tenant-a should not have a receipt yet: %d", len(receipts))
	}

	// The owning tenant can compensate normally; ownership and authority are
	// not merged with tenant-b despite identical run/path/attempt keys.
	receipt, err := manager.ApplyFor("tenant-a", bindingA)
	if err != nil {
		t.Fatalf("owner compensation failed: %v", err)
	}
	if receipt.Outcome != "deleted" || receipt.TenantID != "tenant-a" {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}
	if _, err := os.Stat(pathA); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("owner compensation did not remove resource: %v", err)
	}
}
