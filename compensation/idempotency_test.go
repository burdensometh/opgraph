package compensation

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"opgraph/artifacts"
	"opgraph/model"
)

// TestPhysicalCompensationIsIdempotent verifies that repeating recovery never
// redeems the same compensation twice: Apply returns the stored receipt for
// the same (run, attempt) identity and does not alter the resource again.
func TestPhysicalCompensationIsIdempotent(t *testing.T) {
	root := t.TempDir()
	store, err := artifacts.New(filepath.Join(root, "artifacts"))
	if err != nil {
		t.Fatal(err)
	}
	manager, err := New(filepath.Join(root, "comp"), store)
	if err != nil {
		t.Fatal(err)
	}

	// delete_if_unchanged binding.
	delPath, err := store.Resolve("del.txt")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(delPath, []byte("payload"), 0o644); err != nil {
		t.Fatal(err)
	}
	delDigest, delSize, err := artifacts.DigestFile(delPath)
	if err != nil {
		t.Fatal(err)
	}
	delBinding := model.Binding{RunID: "r", StepID: "del", AttemptID: "att-del", Path: "del.txt", Digest: delDigest, Size: delSize, Mode: model.CompensateDelete, CreatedAt: time.Now()}
	if err := store.Register(delBinding); err != nil {
		t.Fatal(err)
	}
	firstDel, err := manager.Apply(delBinding)
	if err != nil {
		t.Fatal(err)
	}
	if firstDel.Outcome != "deleted" {
		t.Fatalf("delete outcome=%s", firstDel.Outcome)
	}
	if _, err := os.Stat(delPath); !os.IsNotExist(err) {
		t.Fatalf("delete did not remove file: %v", err)
	}
	secondDel, err := manager.Apply(delBinding)
	if err != nil {
		t.Fatalf("second Apply returned error: %v", err)
	}
	if secondDel.CreatedAt != firstDel.CreatedAt || secondDel.Outcome != firstDel.Outcome {
		t.Fatalf("duplicate redemption produced a new receipt: first=%+v second=%+v", firstDel, secondDel)
	}

	// truncate_if_unchanged binding over an appended file.
	appPath, err := store.Resolve("app.log")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(appPath, []byte("base"), 0o644); err != nil {
		t.Fatal(err)
	}
	baseHash, baseSize, err := artifacts.DigestFile(appPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(appPath, []byte("baseextra"), 0o644); err != nil { // replace with appended content
		t.Fatal(err)
	}
	// Simulate an append: file currently "baseextra" (9 bytes); record the
	// post-append digest and the pre-append length/hash.
	postDigest, postSize, err := artifacts.DigestFile(appPath)
	if err != nil {
		t.Fatal(err)
	}
	appBinding := model.Binding{
		RunID: "r", StepID: "app", AttemptID: "att-app", Path: "app.log",
		Digest: postDigest, Size: postSize, OriginalSize: baseSize, OriginalHash: baseHash,
		Mode: model.CompensateTruncate, CreatedAt: time.Now(),
	}
	if err := store.Register(appBinding); err != nil {
		t.Fatal(err)
	}
	firstTrunc, err := manager.Apply(appBinding)
	if err != nil {
		t.Fatal(err)
	}
	if firstTrunc.Outcome != "truncated" || firstTrunc.AfterHash != baseHash {
		t.Fatalf("truncate receipt=%+v", firstTrunc)
	}
	if got, err := os.ReadFile(appPath); err != nil || string(got) != "base" {
		t.Fatalf("truncate content=%q err=%v", got, err)
	}
	secondTrunc, err := manager.Apply(appBinding)
	if err != nil {
		t.Fatalf("second truncate Apply: %v", err)
	}
	if secondTrunc.CreatedAt != firstTrunc.CreatedAt {
		t.Fatalf("truncate compensation redeemed twice: %+v vs %+v", firstTrunc, secondTrunc)
	}
	if got, _ := os.ReadFile(appPath); string(got) != "base" {
		t.Fatalf("second redemption changed content to %q", got)
	}
}
