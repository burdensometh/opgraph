package migration

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"opgraph/recovery"
)

// TestOG10FacadeMigrate exercises the public migration package end to end.
func TestOG10FacadeMigrate(t *testing.T) {
	root := t.TempDir()
	res := filepath.Join(root, "artifacts", "resources", "f.txt")
	if err := os.MkdirAll(filepath.Dir(res), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(res, []byte("facade"), 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte("facade"))
	source := filepath.Join(root, "legacy", "f.jsonl")
	if err := os.MkdirAll(filepath.Dir(source), 0o755); err != nil {
		t.Fatal(err)
	}
	records := []recovery.V1Record{
		{Run: "facade-run", Kind: "run_created", UnixMS: 1704067200000},
		{Run: "facade-run", Kind: "step_succeeded", Step: "s", Attempt: "f-1", UnixMS: 1704067201000,
			Payload: []byte(fmt.Sprintf(`{"path":"f.txt","digest":"%s"}`, hex.EncodeToString(sum[:])))},
	}
	f, err := os.Create(source)
	if err != nil {
		t.Fatal(err)
	}
	if err := recovery.EncodeV1(f, records); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	report, err := Migrate(context.Background(), root, source)
	if err != nil {
		t.Fatal(err)
	}
	if report.Totals.Bindings != 1 || report.Totals.EventsAppended != 3 {
		t.Fatalf("facade report wrong: %+v", report.Totals)
	}
	// Re-running through the facade is a no-op.
	report2, err := New(Config{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	again, err := report2.MigratePath(context.Background(), source)
	if err != nil {
		t.Fatal(err)
	}
	if again.Totals.EventsAppended != 0 {
		t.Fatalf("facade re-run appended %d", again.Totals.EventsAppended)
	}
}
