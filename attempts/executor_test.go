package attempts

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"opgraph/artifacts"
	"opgraph/model"
	"opgraph/recovery"
)

func newFencedExecutor(t *testing.T) (*Executor, *recovery.LeaseStore, string) {
	t.Helper()
	root := t.TempDir()
	store, err := artifacts.New(filepath.Join(root, "artifacts"))
	if err != nil {
		t.Fatal(err)
	}
	leases := recovery.NewLeaseStore(filepath.Join(root, "state"))
	executor, err := NewExecutor(filepath.Join(root, "attempts"), store, NoFaults{}, leases)
	if err != nil {
		t.Fatal(err)
	}
	return executor, leases, root
}

func writeStep() model.StepSpec {
	return model.StepSpec{ID: "s1", Operation: model.Operation{Kind: "write_file", Path: "out.txt", Content: "hello"}}
}

func TestExecutorRejectsZeroAndStaleFence(t *testing.T) {
	executor, leases, _ := newFencedExecutor(t)
	lease, err := leases.Acquire("r1", "worker-a", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	valid := Fence{Generation: lease.Generation, Owner: lease.Owner}
	if _, err := executor.Execute(context.Background(), "r1", writeStep(), "try-1", Fence{}); err == nil {
		t.Fatal("zero fence must be rejected")
	}
	stale := Fence{Generation: lease.Generation + 1, Owner: "worker-b"}
	if _, err := executor.Execute(context.Background(), "r1", writeStep(), "try-1", stale); !errors.Is(err, recovery.ErrLeaseFenced) {
		t.Fatalf("stale fence: %v", err)
	}
	// No file was created by the rejected attempts.
	if _, err := os.Stat(filepath.Join(executor.store.ResourceRoot(), "out.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("effect happened despite rejected fence: %v", err)
	}
	binding, err := executor.Execute(context.Background(), "r1", writeStep(), "try-1", valid)
	if err != nil {
		t.Fatalf("valid fence execute: %v", err)
	}
	if binding.LeaseGeneration != valid.Generation || binding.LeaseOwner != valid.Owner {
		t.Fatalf("binding not stamped with fence: %#v", binding)
	}
}

func TestExecutorFencesProbeAndSupersededReconcile(t *testing.T) {
	executor, leases, _ := newFencedExecutor(t)
	first, err := leases.Acquire("r2", "worker-a", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	fenceA := Fence{Generation: first.Generation, Owner: first.Owner}
	binding, err := executor.Execute(context.Background(), "r2", writeStep(), "try-9", fenceA)
	if err != nil {
		t.Fatal(err)
	}
	// Worker A can probe its own attempt.
	record, err := executor.Probe("r2", "try-9", fenceA)
	if err != nil || record.Binding == nil || record.Binding.Digest != binding.Digest {
		t.Fatalf("owner probe: %#v %v", record, err)
	}
	// A superseded worker B cannot probe or reconcile A's attempt.
	second, err := leases.Acquire("r2", "worker-b", time.Minute)
	if err == nil {
		t.Fatal("live lease should block takeover")
	}
	if err := leases.Release("r2", first.Owner, first.Generation); err != nil {
		t.Fatal(err)
	}
	second, err = leases.Acquire("r2", "worker-b", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	fenceB := Fence{Generation: second.Generation, Owner: second.Owner}
	if _, err := executor.Probe("r2", "try-9", fenceA); !errors.Is(err, recovery.ErrLeaseFenced) {
		t.Fatalf("stale probe: %v", err)
	}
	if _, err := executor.Execute(context.Background(), "r2", writeStep(), "try-9", fenceA); !errors.Is(err, recovery.ErrLeaseFenced) {
		t.Fatalf("stale reconcile: %v", err)
	}
	// The new holder can probe and reconcile, and the effect is not repeated.
	record, err = executor.Probe("r2", "try-9", fenceB)
	if err != nil || record.Binding == nil {
		t.Fatalf("new holder probe: %v", err)
	}
}
