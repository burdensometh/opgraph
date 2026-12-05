package recovery_test

import (
	"errors"
	"os"
	"testing"
	"time"

	"opgraph/recovery"
)

// Two tenants may use the same run id; their hash-chained journals and leases
// must live in independent scopes and never replay each other's events.
func TestOG19JournalTenantScopesAreIndependent(t *testing.T) {
	j, err := recovery.NewJournal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := j.AppendTenant("tenant-a", "shared", "run_created", "", "", map[string]string{"tenant": "a"}); err != nil {
		t.Fatal(err)
	}
	if _, err := j.AppendTenant("tenant-b", "shared", "run_created", "", "", map[string]string{"tenant": "b"}); err != nil {
		t.Fatal(err)
	}
	a, err := j.ReplayTenant("tenant-a", "shared")
	if err != nil || len(a) != 1 {
		t.Fatalf("tenant-a events=%d err=%v", len(a), err)
	}
	b, err := j.ReplayTenant("tenant-b", "shared")
	if err != nil || len(b) != 1 {
		t.Fatalf("tenant-b events=%d err=%v", len(b), err)
	}
	if a[0].TenantID != "tenant-a" || b[0].TenantID != "tenant-b" {
		t.Fatalf("tenant labels not recorded: %q %q", a[0].TenantID, b[0].TenantID)
	}
	// The legacy (default) surface must not see named-tenant journals.
	legacy, err := j.Replay("shared")
	if err != nil {
		t.Fatal(err)
	}
	if len(legacy) != 0 {
		t.Fatalf("default tenant saw %d named-tenant events", len(legacy))
	}
	// Definitions are tenant-scoped too.
	if err := j.SaveDefinitionFor("tenant-a", "shared", []byte(`{"id":"a"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := j.LoadDefinitionFor("tenant-b", "shared"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("tenant-b unexpectedly read tenant-a definition: %v", err)
	}
	if data, err := j.LoadDefinitionFor("tenant-a", "shared"); err != nil || string(data) != `{"id":"a"}` {
		t.Fatalf("tenant-a definition data=%q err=%v", data, err)
	}
}

// Leases for the same run id in different tenants are independent fences.
func TestOG19LeaseTenantScopesAreIndependent(t *testing.T) {
	ls := recovery.NewLeaseStore(t.TempDir())
	la, err := ls.AcquireTenant("tenant-a", "shared", "worker-a", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	lb, err := ls.AcquireTenant("tenant-b", "shared", "worker-b", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if la.Owner != "worker-a" || lb.Owner != "worker-b" || la.Tenant != "tenant-a" || lb.Tenant != "tenant-b" {
		t.Fatalf("leases not tenant-labelled: %+v %+v", la, lb)
	}
	// Same owner identity in the other tenant must not collide with A's lease.
	if _, err := ls.AcquireTenant("tenant-a", "shared", "worker-c", time.Minute); !errors.Is(err, recovery.ErrLeaseHeld) {
		t.Fatalf("expected lease held in tenant-a, got %v", err)
	}
	if err := ls.ReleaseTenant("tenant-a", "shared", "worker-a", la.Generation); err != nil {
		t.Fatal(err)
	}
	if err := ls.ValidateTenant("tenant-b", "shared", lb.Generation, "worker-b"); err != nil {
		t.Fatalf("tenant-b lease disturbed by tenant-a release: %v", err)
	}
	// After releasing A, A can acquire again in its own scope; B's lease is
	// untouched by A's release/reacquire.
	if _, err := ls.AcquireTenant("tenant-a", "shared", "worker-a2", time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := ls.ValidateTenant("tenant-b", "shared", lb.Generation, "worker-b"); err != nil {
		t.Fatalf("tenant-b lease lost: %v", err)
	}
}
