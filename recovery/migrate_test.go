package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"opgraph/artifacts"
	"opgraph/attempts"
	"opgraph/model"
)

// og10SHA256Hex returns the full lowercase sha256 of s.
func og10SHA256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// og10WriteV1 encodes records with the real v1 encoder into path.
func og10WriteV1(t *testing.T, path string, records []V1Record) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := EncodeV1(f, records); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func og10WriteResource(t *testing.T, root, rel, content string) {
	t.Helper()
	abs := filepath.Join(root, "artifacts", "resources", filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(abs, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func og10ReadFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func og10TestStore(t *testing.T, root string) *artifacts.Store {
	t.Helper()
	s, err := artifacts.New(filepath.Join(root, "artifacts"))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func og10PendingByReason(ps []artifacts.PendingArtifact, reason string) artifacts.PendingArtifact {
	for _, p := range ps {
		if p.Reason == reason {
			return p
		}
	}
	return artifacts.PendingArtifact{}
}

func og10SnapshotResources(t *testing.T, root string) map[string]string {
	t.Helper()
	out := map[string]string{}
	resRoot := filepath.Join(root, "artifacts", "resources")
	_ = filepath.WalkDir(resRoot, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		rel, _ := filepath.Rel(resRoot, path)
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		out[filepath.ToSlash(rel)] = string(b)
		return nil
	})
	return out
}

func og10MapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

type og10BindingProbe struct {
	RunID     string `json:"run_id"`
	StepID    string `json:"step_id"`
	AttemptID string `json:"attempt_id"`
	Path      string `json:"path"`
	Digest    string `json:"digest"`
	Mode      string `json:"mode"`
}

// TestOG10MigrateFixtureRebuildsOrderChainAndBinding exercises the shipped v1
// fixture: order is rebuilt, the chain verifies, the legacy truncated digest
// is upgraded to a verified full-digest binding, and provenance is retained.
func TestOG10MigrateFixtureRebuildsOrderChainAndBinding(t *testing.T) {
	root := t.TempDir()
	// The fixture's legacy digest is the 32-hex prefix of sha256("test").
	og10WriteResource(t, root, "release/manifest.txt", "test")
	store := og10TestStore(t, root)
	executor, err := attempts.NewExecutor(filepath.Join(root, "attempts"), store, attempts.NoFaults{})
	if err != nil {
		t.Fatal(err)
	}
	migrator, err := NewV1Migrator(V1MigrationConfig{Root: root, Artifacts: store, Receipts: executor})
	if err != nil {
		t.Fatal(err)
	}

	report, err := migrator.MigratePath(context.Background(), "testdata/v1/basic.jsonl")
	if err != nil {
		t.Fatalf("MigrateV1: %v", err)
	}
	if report.Totals.Records != 2 || report.Totals.Runs != 1 || report.Totals.EventsAppended != 3 {
		t.Fatalf("unexpected totals: %+v", report.Totals)
	}
	run := report.Runs[0]
	if run.RunID != "legacy-run-1" || run.Status != "migrated" || run.EventsAppended != 3 {
		t.Fatalf("unexpected run report: %+v", run)
	}
	if len(run.Bindings) != 1 {
		t.Fatalf("bindings=%d", len(run.Bindings))
	}
	b := run.Bindings[0]
	if b.AttemptID != "legacy-attempt-1" || b.StepID != "prepare" || b.Path != "release/manifest.txt" {
		t.Fatalf("binding identity wrong: %+v", b)
	}
	if b.VerifiedDigest != og10SHA256Hex("test") || b.Size != 4 {
		t.Fatalf("verified digest/size wrong: %+v", b)
	}
	if b.Mode != "delete_if_unchanged" || !b.ReceiptRestored {
		t.Fatalf("mode/receipt wrong: %+v", b)
	}
	if len(run.Pending) != 0 {
		t.Fatalf("unexpected pending: %+v", run.Pending)
	}

	j, err := NewJournal(filepath.Join(root, "state"))
	if err != nil {
		t.Fatal(err)
	}
	events, err := j.Replay("legacy-run-1")
	if err != nil {
		t.Fatalf("rebuilt chain does not verify: %v", err)
	}
	if len(events) != 3 {
		t.Fatalf("events=%d want 3", len(events))
	}
	wantTypes := []string{"run_created", "effect_applied", "step_succeeded"}
	for i, want := range wantTypes {
		if events[i].Type != want {
			t.Fatalf("event %d type=%s want %s", i, events[i].Type, want)
		}
		if events[i].Seq != uint64(i+1) {
			t.Fatalf("seq=%d want %d", events[i].Seq, i+1)
		}
		if events[i].Migrated == nil || events[i].Migrated.Source != MigrationSourceV1 {
			t.Fatalf("event %d missing v1 provenance", i)
		}
	}
	// Historical timestamps survive the rebuild.
	if got := events[0].At.UnixMilli(); got != 1704067200000 {
		t.Fatalf("run_created At=%d want 1704067200000", got)
	}
	if got := events[2].At.UnixMilli(); got != 1704067201000 {
		t.Fatalf("step_succeeded At=%d want 1704067201000", got)
	}
	// The untouched legacy line is preserved inside the chain provenance.
	if !bytes.Contains(events[2].Migrated.RawRecord, []byte(`"legacy-attempt-1"`)) {
		t.Fatalf("raw legacy record not retained: %s", events[2].Migrated.RawRecord)
	}
	// The effect event carries a full v2 binding that projects correctly.
	var binding og10BindingProbe
	if err := json.Unmarshal(events[1].Data, &binding); err != nil {
		t.Fatal(err)
	}
	if binding.Digest != og10SHA256Hex("test") || binding.RunID != "legacy-run-1" {
		t.Fatalf("effect data binding wrong: %+v", binding)
	}
	// The registered binding is observable through the artifact store.
	bindings, err := store.List("legacy-run-1")
	if err != nil || len(bindings) != 1 {
		t.Fatalf("store bindings=%d err=%v", len(bindings), err)
	}
	if bindings[0].Digest != og10SHA256Hex("test") {
		t.Fatalf("registered digest not upgraded: %s", bindings[0].Digest)
	}
	// The restored attempt receipt lets the v2 executor Probe the old identity.
	receipt, err := executor.Probe("legacy-run-1", "legacy-attempt-1")
	if err != nil || receipt.Binding == nil || receipt.Status != model.StepSucceeded {
		t.Fatalf("restored receipt wrong: %+v err=%v", receipt, err)
	}
	if _, err := os.Stat(run.Checkpoint); err != nil {
		t.Fatalf("checkpoint missing: %v", err)
	}
}

// TestOG10MigrationIsReentrant proves a second invocation appends nothing and
// leaves the journal byte-identical.
func TestOG10MigrationIsReentrant(t *testing.T) {
	root := t.TempDir()
	og10WriteResource(t, root, "release/manifest.txt", "test")
	source := "testdata/v1/basic.jsonl"

	if _, err := MigrateV1(context.Background(), root, source); err != nil {
		t.Fatal(err)
	}
	journalPath := filepath.Join(root, "state", "runs", "legacy-run-1", "events.jsonl")
	first, err := os.ReadFile(journalPath)
	if err != nil {
		t.Fatal(err)
	}
	firstSum := og10SHA256Hex(string(first))

	report2, err := MigrateV1(context.Background(), root, source)
	if err != nil {
		t.Fatalf("second migration: %v", err)
	}
	run2 := report2.Runs[0]
	if run2.Status != "already_current" || run2.EventsAppended != 0 || run2.EntriesSkipped != 3 {
		t.Fatalf("second run not a no-op: %+v", run2)
	}
	second, err := os.ReadFile(journalPath)
	if err != nil {
		t.Fatal(err)
	}
	if og10SHA256Hex(string(second)) != firstSum {
		t.Fatal("journal was rewritten or appended on re-run")
	}
	store := og10TestStore(t, root)
	if bs, _ := store.List("legacy-run-1"); len(bs) != 1 {
		t.Fatalf("bindings duplicated: %d", len(bs))
	}
	if ps, _ := store.ListPending("legacy-run-1"); len(ps) != 0 {
		t.Fatalf("pending unexpected: %d", len(ps))
	}

	// A third run through the Journal-attached API with explicit handles.
	j, _ := NewJournal(filepath.Join(root, "state"))
	report3, err := j.MigrateV1(context.Background(), source, store)
	if err != nil {
		t.Fatalf("third migration via Journal: %v", err)
	}
	if report3.Totals.EventsAppended != 0 {
		t.Fatalf("third migration appended %d", report3.Totals.EventsAppended)
	}
}

// TestOG10UnprovableClaimsEnterPendingAndResourcesSurvive covers every proof
// failure class and asserts nothing is bound, duplicated or deleted.
func TestOG10UnprovableClaimsEnterPendingAndResourcesSurvive(t *testing.T) {
	root := t.TempDir()
	legacyDir := filepath.Join(root, "legacy")
	source := filepath.Join(legacyDir, "pend.jsonl")

	og10WriteResource(t, root, "data/changed.txt", "actual-content")
	og10WriteResource(t, root, "data/no-digest.txt", "x")
	before := og10SnapshotResources(t, root)

	records := []V1Record{
		{Run: "pend-1", Kind: "run_created", UnixMS: 1704067200000, Payload: []byte(`{"definition":"pend-def","version":1}`)},
		{Run: "pend-1", Kind: "step_succeeded", Step: "missing", Attempt: "a-missing", UnixMS: 1704067201000,
			Payload: []byte(fmt.Sprintf(`{"path":"nope/missing.txt","digest":"%s"}`, og10SHA256Hex("ghost")))},
		{Run: "pend-1", Kind: "step_succeeded", Step: "changed", Attempt: "a-changed", UnixMS: 1704067202000,
			Payload: []byte(fmt.Sprintf(`{"path":"data/changed.txt","digest":"%s"}`, og10SHA256Hex("claimed-content")))},
		{Run: "pend-1", Kind: "step_succeeded", Step: "", Attempt: "a-noid", UnixMS: 1704067203000,
			Payload: []byte(fmt.Sprintf(`{"path":"data/noid.txt","digest":"%s"}`, og10SHA256Hex("noid")))},
		{Run: "pend-1", Kind: "step_succeeded", Step: "escape", Attempt: "a-escape", UnixMS: 1704067204000,
			Payload: []byte(`{"path":"../escape.txt","digest":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}`)},
		{Run: "pend-1", Kind: "step_succeeded", Step: "nodigest", Attempt: "a-nodigest", UnixMS: 1704067205000,
			Payload: []byte(`{"path":"data/no-digest.txt"}`)},
	}
	og10WriteV1(t, source, records)

	report, err := MigrateV1(context.Background(), root, source)
	if err != nil {
		t.Fatal(err)
	}
	run := report.Runs[0]
	if run.EventsAppended != len(records) {
		t.Fatalf("records-only migration should append %d plain events, got %d", len(records), run.EventsAppended)
	}
	if len(run.Bindings) != 0 {
		t.Fatalf("no claim is provable, bindings=%d", len(run.Bindings))
	}
	store := og10TestStore(t, root)
	pending, err := store.ListPending("pend-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 5 {
		t.Fatalf("pending=%d want 5: %+v", len(pending), pending)
	}
	reasons := map[string]int{}
	for _, p := range pending {
		reasons[p.Reason]++
		if p.Status != artifacts.PendingStatusPending {
			t.Fatalf("status=%s", p.Status)
		}
	}
	wantReasons := map[string]int{
		artifacts.PendingReasonResourceMissing: 1,
		artifacts.PendingReasonDigestMismatch:  1,
		artifacts.PendingReasonMissingIdentity: 1,
		artifacts.PendingReasonPathEscape:      1,
		artifacts.PendingReasonMissingDigest:   1,
	}
	for reason, want := range wantReasons {
		if reasons[reason] != want {
			t.Fatalf("reason %s count=%d want %d (all=%v)", reason, reasons[reason], want, reasons)
		}
	}
	changed := og10PendingByReason(pending, artifacts.PendingReasonDigestMismatch)
	if changed.ObservedDigest != og10SHA256Hex("actual-content") || changed.ObservedSize != int64(len("actual-content")) {
		t.Fatalf("observed evidence wrong: %+v", changed)
	}
	if got := og10ReadFile(t, filepath.Join(root, "artifacts", "resources", "data", "changed.txt")); got != "actual-content" {
		t.Fatalf("claimed resource was modified: %q", got)
	}
	if after := og10SnapshotResources(t, root); !og10MapsEqual(after, before) {
		t.Fatalf("resource tree changed by migration:\nbefore=%v\nafter=%v", before, after)
	}
	if bs, _ := store.List("pend-1"); len(bs) != 0 {
		t.Fatalf("bindings must be empty: %+v", bs)
	}

	// Re-run: deterministic queue identity means no duplicate queue files.
	if _, err := MigrateV1(context.Background(), root, source); err != nil {
		t.Fatal(err)
	}
	pendingDir := filepath.Join(root, "artifacts", "pending", "pend-1")
	entries, err := os.ReadDir(pendingDir)
	if err != nil {
		t.Fatalf("pending dir: %v", err)
	}
	if len(entries) != 5 {
		t.Fatalf("pending files after re-run=%d want 5", len(entries))
	}
	pending2, _ := store.ListPending("pend-1")
	if len(pending2) != 5 {
		t.Fatalf("pending after re-run=%d want 5", len(pending2))
	}
}

// TestOG10MigrationInterruptionResumesAndRepairsTornTail simulates a crash
// after a durable prefix plus a torn final journal line, then reopens.
func TestOG10MigrationInterruptionResumesAndRepairsTornTail(t *testing.T) {
	root := t.TempDir()
	legacyDir := filepath.Join(root, "legacy")
	source := filepath.Join(legacyDir, "interrupt.jsonl")
	contents := map[string]string{"s1": "one", "s2": "two", "s3": "three", "s4": "four"}
	records := []V1Record{{Run: "int-run", Kind: "run_created", UnixMS: 1704067200000, Payload: []byte(`{"definition":"int-def","version":1}`)}}
	for i, id := range []string{"s1", "s2", "s3", "s4"} {
		content := contents[id]
		og10WriteResource(t, root, "r/"+id+".txt", content)
		records = append(records, V1Record{
			Run: "int-run", Kind: "step_succeeded", Step: id, Attempt: "a-" + id,
			UnixMS:  int64(1704067201000 + i*1000),
			Payload: []byte(fmt.Sprintf(`{"path":"r/%s.txt","digest":"%s"}`, id, og10SHA256Hex(content))),
		})
	}
	og10WriteV1(t, source, records)

	interrupted := errors.New("simulated migration interruption")
	calls := 0
	m, err := NewV1Migrator(V1MigrationConfig{
		Root: root,
		EntryHook: func(seq uint64, ev Event) error {
			calls++
			if calls == 3 {
				return interrupted
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	rep, err := m.MigratePath(context.Background(), source)
	if !errors.Is(err, interrupted) {
		t.Fatalf("expected interruption sentinel, got %v", err)
	}
	if rep == nil || len(rep.Runs) == 0 || rep.Runs[0].EventsAppended != 3 {
		t.Fatalf("interrupted report wrong: %+v", rep)
	}
	j, _ := NewJournal(filepath.Join(root, "state"))
	events, err := j.Replay("int-run")
	if err != nil {
		t.Fatalf("committed prefix must verify: %v", err)
	}
	if len(events) != 3 {
		t.Fatalf("committed prefix=%d want 3", len(events))
	}

	// Simulate a torn append (crash mid-write of the next record).
	journalPath := j.EventPath("int-run")
	f, err := os.OpenFile(journalPath, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"seq":99,"run_id":"int-run","type":"x`); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if _, err := j.Replay("int-run"); !errors.Is(err, ErrTruncatedTail) {
		t.Fatalf("expected truncated tail, got %v", err)
	}

	// Reopen and re-run with no hook: repair, resume and converge.
	report, err := MigrateV1(context.Background(), root, source)
	if err != nil {
		t.Fatalf("resume migration: %v", err)
	}
	run := report.Runs[0]
	if run.Status != "resumed" || run.EventsAppended != 6 || run.EntriesSkipped != 3 {
		t.Fatalf("resume report wrong: %+v", run)
	}
	events, err = j.Replay("int-run")
	if err != nil {
		t.Fatalf("final chain invalid after resume: %v", err)
	}
	if len(events) != 9 {
		t.Fatalf("final events=%d want 9", len(events))
	}
	keys := map[string]bool{}
	for _, ev := range events {
		if ev.Migrated != nil {
			if keys[ev.Migrated.DedupKey] {
				t.Fatalf("duplicate dedup key %s", ev.Migrated.DedupKey)
			}
			keys[ev.Migrated.DedupKey] = true
		}
	}
	store := og10TestStore(t, root)
	bindings, _ := store.List("int-run")
	if len(bindings) != 4 {
		t.Fatalf("bindings=%d want 4", len(bindings))
	}

	// One more reopen: nothing new, chain stable.
	journalBytes, _ := os.ReadFile(journalPath)
	if _, err := MigrateV1(context.Background(), root, source); err != nil {
		t.Fatal(err)
	}
	journalBytes2, _ := os.ReadFile(journalPath)
	if !bytes.Equal(journalBytes, journalBytes2) {
		t.Fatal("final re-run changed the journal")
	}
}

// TestOG10MixedV1V2TailReopenIsIdempotent migrates, lets native v2 events
// append to the same chain (the mixed tail), then reopens the migration.
func TestOG10MixedV1V2TailReopenIsIdempotent(t *testing.T) {
	root := t.TempDir()
	og10WriteResource(t, root, "release/manifest.txt", "test")
	source := "testdata/v1/basic.jsonl"
	if _, err := MigrateV1(context.Background(), root, source); err != nil {
		t.Fatal(err)
	}
	j, _ := NewJournal(filepath.Join(root, "state"))
	// Native v2 continuation tail appended by the running engine.
	if _, err := j.Append("legacy-run-1", "run_resumed", "", "", map[string]any{"lease_generation": 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append("legacy-run-1", "step_started", "prepare", "v2-native-attempt", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append("legacy-run-1", "run_completed", "", "", nil); err != nil {
		t.Fatal(err)
	}
	journalPath := j.EventPath("legacy-run-1")
	before, _ := os.ReadFile(journalPath)

	report, err := MigrateV1(context.Background(), root, source)
	if err != nil {
		t.Fatalf("re-migration over mixed tail: %v", err)
	}
	run := report.Runs[0]
	if run.EventsAppended != 0 || run.EntriesSkipped != 3 || run.Status != "already_current" {
		t.Fatalf("mixed-tail re-run must be a no-op: %+v", run)
	}
	events, err := j.Replay("legacy-run-1")
	if err != nil {
		t.Fatalf("mixed chain must verify: %v", err)
	}
	if len(events) != 6 {
		t.Fatalf("events=%d want 6 (3 migrated + 3 native)", len(events))
	}
	after, _ := os.ReadFile(journalPath)
	if !bytes.Equal(before, after) {
		t.Fatal("re-migration rewrote the mixed-tail journal")
	}
}

// TestOG10InteriorCorruptionAbortsWithoutWrites ensures corrupt old facts are
// never "repaired" by rewriting history.
func TestOG10InteriorCorruptionAbortsWithoutWrites(t *testing.T) {
	root := t.TempDir()
	og10WriteResource(t, root, "release/manifest.txt", "test")
	source := "testdata/v1/basic.jsonl"
	if _, err := MigrateV1(context.Background(), root, source); err != nil {
		t.Fatal(err)
	}
	journalPath := filepath.Join(root, "state", "runs", "legacy-run-1", "events.jsonl")
	raw, err := os.ReadFile(journalPath)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := bytes.Replace(raw, []byte(`"type":"effect_applied"`), []byte(`"type":"effect_applied_tampered"`), 1)
	if err := os.WriteFile(journalPath, corrupt, 0o644); err != nil {
		t.Fatal(err)
	}
	beforeCorrupt := append([]byte(nil), corrupt...)

	_, err = MigrateV1(context.Background(), root, source)
	if !errors.Is(err, ErrCorruptJournal) {
		t.Fatalf("expected ErrCorruptJournal, got %v", err)
	}
	after, _ := os.ReadFile(journalPath)
	if !bytes.Equal(after, beforeCorrupt) {
		t.Fatal("migration modified a corrupt journal")
	}
}

// TestOG10OrphanScanQueuesUnownedResources.
func TestOG10OrphanScanQueuesUnownedResources(t *testing.T) {
	root := t.TempDir()
	og10WriteResource(t, root, "owned.txt", "owned-content")
	og10WriteResource(t, root, "stray.bin", "nobody-owns-me")
	source := filepath.Join(root, "legacy", "orph.jsonl")
	records := []V1Record{
		{Run: "orph-run", Kind: "run_created", UnixMS: 1704067200000},
		{Run: "orph-run", Kind: "step_succeeded", Step: "own", Attempt: "own-1", UnixMS: 1704067201000,
			Payload: []byte(fmt.Sprintf(`{"path":"owned.txt","digest":"%s"}`, og10SHA256Hex("owned-content")))},
	}
	og10WriteV1(t, source, records)

	m, err := NewV1Migrator(V1MigrationConfig{Root: root, ScanOrphans: true})
	if err != nil {
		t.Fatal(err)
	}
	report, err := m.MigratePath(context.Background(), source)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Orphans) != 1 || report.Orphans[0].Path != "stray.bin" || report.Orphans[0].Reason != artifacts.PendingReasonOrphanResource {
		t.Fatalf("orphans wrong: %+v", report.Orphans)
	}
	store := og10TestStore(t, root)
	orphans, err := store.ListPending("")
	if err != nil || len(orphans) != 1 {
		t.Fatalf("orphan pending list=%d err=%v", len(orphans), err)
	}
	if got := og10ReadFile(t, filepath.Join(root, "artifacts", "resources", "stray.bin")); got != "nobody-owns-me" {
		t.Fatal("orphan resource was altered")
	}
	// Re-run keeps a single orphan queue entry.
	if _, err := m.MigratePath(context.Background(), source); err != nil {
		t.Fatal(err)
	}
	orphans2, _ := store.ListPending("")
	if len(orphans2) != 1 {
		t.Fatalf("orphan duplicated: %d", len(orphans2))
	}
}

// TestOG10SemanticClaimBindsWithoutResourceFile covers synthesize-style
// legacy products, whose proof is the attested attempt record itself.
func TestOG10SemanticClaimBindsWithoutResourceFile(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "legacy", "sem.jsonl")
	digest := og10SHA256Hex("announcement")
	records := []V1Record{
		{Run: "sem-run", Kind: "run_created", UnixMS: 1704067200000},
		{Run: "sem-run", Kind: "step_succeeded", Step: "announce", Attempt: "sem-1", UnixMS: 1704067201000,
			Payload: []byte(fmt.Sprintf(`{"path":"synthetic://announce","digest":"%s","operation":"synthesize"}`, digest))},
	}
	og10WriteV1(t, source, records)
	report, err := MigrateV1(context.Background(), root, source)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Runs[0].Bindings) != 1 {
		t.Fatalf("semantic binding missing: %+v", report.Runs[0].Bindings)
	}
	store := og10TestStore(t, root)
	bs, err := store.List("sem-run")
	if err != nil || len(bs) != 1 {
		t.Fatalf("store bindings=%d err=%v", len(bs), err)
	}
	if bs[0].Mode != model.CompensateSemantic || bs[0].Digest != digest {
		t.Fatalf("semantic binding wrong: %+v", bs[0])
	}
}

// TestOG10DirectorySourceDiscoversMultipleRuns.
func TestOG10DirectorySourceDiscoversMultipleRuns(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "v1dir")
	og10WriteResource(t, root, "a.txt", "A")
	og10WriteResource(t, root, "b.txt", "B")
	og10WriteV1(t, filepath.Join(dir, "a.jsonl"), []V1Record{
		{Run: "dir-a", Kind: "run_created", UnixMS: 1},
		{Run: "dir-a", Kind: "step_succeeded", Step: "s", Attempt: "aa", UnixMS: 2,
			Payload: []byte(fmt.Sprintf(`{"path":"a.txt","digest":"%s"}`, og10SHA256Hex("A")))},
	})
	og10WriteV1(t, filepath.Join(dir, "b.jsonl"), []V1Record{
		{Run: "dir-b", Kind: "run_created", UnixMS: 1},
		{Run: "dir-b", Kind: "step_succeeded", Step: "s", Attempt: "bb", UnixMS: 2,
			Payload: []byte(fmt.Sprintf(`{"path":"b.txt","digest":"%s"}`, og10SHA256Hex("B")))},
	})
	report, err := MigrateV1(context.Background(), root, dir)
	if err != nil {
		t.Fatal(err)
	}
	if report.Totals.Files != 2 || report.Totals.Runs != 2 || report.Totals.Bindings != 2 {
		t.Fatalf("directory migration totals wrong: %+v", report.Totals)
	}
	if _, err := MigrateV1(context.Background(), root, filepath.Join(root, "no-such-dir")); !errors.Is(err, ErrMigrationSource) {
		t.Fatalf("missing source should wrap ErrMigrationSource, got %v", err)
	}
	empty := filepath.Join(root, "empty")
	if err := os.MkdirAll(empty, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := MigrateV1(context.Background(), root, empty); !errors.Is(err, ErrMigrationSource) {
		t.Fatalf("empty dir should fail with ErrMigrationSource, got %v", err)
	}
}
