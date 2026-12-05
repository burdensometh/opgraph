package recovery

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"opgraph/artifacts"
	"opgraph/model"
	"opgraph/workflow"
)

// MigrationSourceV1 is the provenance source marker for records rebuilt from
// the legacy v1 JSONL entry point.
const MigrationSourceV1 = "v1"

// Migration sentinels. Callers can use errors.Is to distinguish a safe
// re-run condition from corruption.
var (
	ErrMigrationSource    = errors.New("v1 migration source is invalid")
	ErrMigrationConflict  = errors.New("v1 migration provenance conflicts with the existing journal order")
	ErrMigrationMixedTail = errors.New("v1 migration cannot append missing records across a mixed v1/v2 tail")
	ErrDefinitionConflict = errors.New("seeded definition conflicts with the stored run definition")
)

// AttemptReceiptRestorer is satisfied by *attempts.Executor. It lets migration
// reconstruct durable attempt receipts for proven legacy effects.
type AttemptReceiptRestorer interface {
	RestoreReceipt(model.AttemptRecord) error
}

// MigrationEntryHook is invoked after each reconstructed event is durably
// appended. Returning an error aborts the migration; the committed prefix is
// a valid chain and a later MigratePath resumes without duplicating anything.
type MigrationEntryHook func(seq uint64, event Event) error

// V1MigrationConfig configures a reentrant v1 -> v2 migration.
type V1MigrationConfig struct {
	// Root is the engine data root containing state/ and artifacts/.
	Root string
	// Journal defaults to NewJournal(Root/state).
	Journal *Journal
	// Artifacts defaults to artifacts.New(Root/artifacts).
	Artifacts *artifacts.Store
	// Receipts restores attempt receipts (wire *attempts.Executor in).
	Receipts AttemptReceiptRestorer
	// Definitions seeds definition.json for legacy runs keyed by run id.
	Definitions map[string]model.Definition
	// DefinitionDir is scanned for <run-id>.json definition files.
	DefinitionDir string
	// StrictDigest requires exact claimed/verified digest equality. With the
	// default (false), a legacy digest that is a >=32-hex prefix of the
	// verified full digest is accepted as fingerprint evidence.
	StrictDigest bool
	// ScanOrphans additionally queues resource files no claim/binding covers.
	ScanOrphans bool
	// EntryHook observes durable progress (mainly for crash/interrupt tests).
	EntryHook MigrationEntryHook
	// Now overrides the clock (tests).
	Now func() time.Time
}

// V1MigrationReport is the observable result of one migration invocation.
type V1MigrationReport struct {
	Source     string                      `json:"source"`
	StartedAt  time.Time                   `json:"started_at"`
	FinishedAt time.Time                   `json:"finished_at,omitempty"`
	Files      []V1SourceReport            `json:"files"`
	Runs       []V1RunReport               `json:"runs"`
	Orphans    []artifacts.PendingArtifact `json:"orphans,omitempty"`
	Totals     V1MigrationTotals           `json:"totals"`
}

// V1SourceReport describes one legacy input file.
type V1SourceReport struct {
	Path             string   `json:"path"`
	Name             string   `json:"name"`
	SHA256           string   `json:"sha256"`
	Records          int      `json:"records"`
	MixedV2TailLines int      `json:"mixed_v2_tail_lines,omitempty"`
	Runs             []string `json:"runs"`
}

// V1RunReport describes the migration of one legacy run.
type V1RunReport struct {
	RunID            string                      `json:"run_id"`
	SourceFile       string                      `json:"source_file"`
	Status           string                      `json:"status"` // migrated | resumed | already_current
	DefinitionSeeded bool                        `json:"definition_seeded"`
	EventsBefore     int                         `json:"events_before"`
	EntriesSkipped   int                         `json:"entries_skipped"`
	EventsAppended   int                         `json:"events_appended"`
	AppendedSeqs     []uint64                    `json:"appended_seqs,omitempty"`
	Bindings         []V1BindingReport           `json:"bindings"`
	Pending          []artifacts.PendingArtifact `json:"pending"`
	Checkpoint       string                      `json:"checkpoint,omitempty"`
}

// V1BindingReport records one attribution proven and bound during migration.
type V1BindingReport struct {
	RunID           string                 `json:"run_id"`
	StepID          string                 `json:"step_id"`
	AttemptID       string                 `json:"attempt_id"`
	Path            string                 `json:"path"`
	ClaimedDigest   string                 `json:"claimed_digest,omitempty"`
	VerifiedDigest  string                 `json:"verified_digest"`
	Size            int64                  `json:"size"`
	Mode            model.CompensationMode `json:"mode"`
	ReceiptRestored bool                   `json:"receipt_restored"`
}

// V1MigrationTotals aggregates a report.
type V1MigrationTotals struct {
	Files          int `json:"files"`
	Records        int `json:"records"`
	Runs           int `json:"runs"`
	EventsAppended int `json:"events_appended"`
	Bindings       int `json:"bindings"`
	Pending        int `json:"pending"`
}

// V1Checkpoint is the per-run migration ledger written beside events.jsonl.
// The hash-chained journal's migrated provenance is the source of truth; the
// checkpoint is an audit marker and a convenience for operators.
type V1Checkpoint struct {
	RunID         string                      `json:"run_id"`
	SourceFile    string                      `json:"source_file"`
	SourceSHA256  string                      `json:"source_sha256,omitempty"`
	MigratedAt    time.Time                   `json:"migrated_at"`
	PlanEntries   int                         `json:"plan_entries"`
	CommittedKeys []string                    `json:"committed_keys"`
	AppendedSeqs  []uint64                    `json:"appended_seqs,omitempty"`
	Bindings      []V1BindingReport           `json:"bindings"`
	Pending       []artifacts.PendingArtifact `json:"pending"`
}

// V1Migrator runs reentrant v1 migrations against a v2 state/artifact layout.
type V1Migrator struct {
	cfg   V1MigrationConfig
	now   func() time.Time
	j     *Journal
	store *artifacts.Store
}

// NewV1Migrator validates config and builds missing journal/store handles.
func NewV1Migrator(cfg V1MigrationConfig) (*V1Migrator, error) {
	m := &V1Migrator{cfg: cfg, now: time.Now}
	if cfg.Now != nil {
		m.now = cfg.Now
	}
	j := cfg.Journal
	if j == nil {
		if cfg.Root == "" {
			return nil, errors.New("v1 migration requires Root or an existing Journal")
		}
		nj, err := NewJournal(filepath.Join(cfg.Root, "state"))
		if err != nil {
			return nil, err
		}
		j = nj
	}
	m.j = j
	a := cfg.Artifacts
	if a == nil {
		if cfg.Root == "" {
			return nil, errors.New("v1 migration requires Artifacts or Root")
		}
		na, err := artifacts.New(filepath.Join(cfg.Root, "artifacts"))
		if err != nil {
			return nil, err
		}
		a = na
	}
	m.store = a
	return m, nil
}

// MigrateV1 is the one-shot entry point: migrate a v1 JSONL file or directory
// tree into root/state and root/artifacts.
func MigrateV1(ctx context.Context, root, legacyPath string) (*V1MigrationReport, error) {
	m, err := NewV1Migrator(V1MigrationConfig{Root: root})
	if err != nil {
		return nil, err
	}
	return m.MigratePath(ctx, legacyPath)
}

// MigrateV1 attaches a migration to an existing journal and artifact store.
func (j *Journal) MigrateV1(ctx context.Context, legacyPath string, store *artifacts.Store) (*V1MigrationReport, error) {
	m, err := NewV1Migrator(V1MigrationConfig{Journal: j, Artifacts: store})
	if err != nil {
		return nil, err
	}
	return m.MigratePath(ctx, legacyPath)
}

type v1Source struct {
	Path string
	Dir  string
	Name string
	Data []byte
}

type runSegment struct {
	run   string
	items []V1Line
}

type plannedEntry struct {
	key     string
	event   Event
	binding *model.Binding
}

// MigratePath migrates the given legacy file or directory. It is safe to call
// repeatedly and concurrently with the same stable migration owner only via
// the per-run lease; re-running after interruption converges to one chain.
func (m *V1Migrator) MigratePath(ctx context.Context, legacyPath string) (*V1MigrationReport, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sources, err := discoverV1Sources(legacyPath)
	if err != nil {
		return nil, err
	}
	rep := &V1MigrationReport{Source: legacyPath, StartedAt: m.now().UTC()}
	for _, src := range sources {
		if err := ctx.Err(); err != nil {
			rep.FinishedAt = m.now().UTC()
			rep.aggregate()
			return rep, err
		}
		lines, mixedTail, err := decodeV1Source(src.Data)
		if err != nil {
			return rep, fmt.Errorf("%w: %s: %v", ErrMigrationSource, src.Path, err)
		}
		srcRep := V1SourceReport{
			Path:             src.Path,
			Name:             src.Name,
			SHA256:           sha256Hex(src.Data),
			Records:          len(lines),
			MixedV2TailLines: mixedTail,
		}
		for _, seg := range groupV1Lines(lines) {
			srcRep.Runs = append(srcRep.Runs, seg.run)
			runRep, merr := m.migrateRun(ctx, src, seg)
			if merr != nil {
				rep.Files = append(rep.Files, srcRep)
				rep.FinishedAt = m.now().UTC()
				rep.aggregate()
				if runRep != nil {
					rep.Runs = append(rep.Runs, *runRep)
				}
				return rep, merr
			}
			rep.Runs = append(rep.Runs, *runRep)
		}
		rep.Files = append(rep.Files, srcRep)
	}
	if m.cfg.ScanOrphans {
		orphans, err := m.scanOrphans()
		if err != nil {
			return rep, err
		}
		rep.Orphans = append(rep.Orphans, orphans...)
	}
	rep.FinishedAt = m.now().UTC()
	rep.aggregate()
	return rep, nil
}

func (r *V1MigrationReport) aggregate() {
	r.Totals = V1MigrationTotals{Files: len(r.Files)}
	for _, f := range r.Files {
		r.Totals.Records += f.Records
	}
	r.Totals.Runs = len(r.Runs)
	for _, rr := range r.Runs {
		r.Totals.EventsAppended += rr.EventsAppended
		r.Totals.Bindings += len(rr.Bindings)
		r.Totals.Pending += len(rr.Pending)
	}
	r.Totals.Pending += len(r.Orphans)
}

func discoverV1Sources(legacyPath string) ([]v1Source, error) {
	st, err := os.Stat(legacyPath)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrMigrationSource, err)
	}
	if !st.IsDir() {
		data, err := os.ReadFile(legacyPath)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrMigrationSource, err)
		}
		return []v1Source{{Path: legacyPath, Dir: filepath.Dir(legacyPath), Name: filepath.Base(legacyPath), Data: data}}, nil
	}
	var out []v1Source
	err = filepath.WalkDir(legacyPath, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		name := d.Name()
		if strings.HasPrefix(name, ".") {
			return nil
		}
		lower := strings.ToLower(name)
		if !strings.HasSuffix(lower, ".jsonl") && !strings.HasSuffix(lower, ".ndjson") && !strings.HasSuffix(lower, ".log") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		out = append(out, v1Source{Path: path, Dir: filepath.Dir(path), Name: name, Data: data})
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: no .jsonl legacy records found under %s", ErrMigrationSource, legacyPath)
	}
	return out, nil
}

// decodeV1Source uses the real v1 codec for the normal path. If the stream has
// a mixed tail of v2-shaped event lines, those are counted and separated
// instead of failing the whole migration.
func decodeV1Source(data []byte) ([]V1Line, int, error) {
	lines, err := DecodeV1Lines(bytes.NewReader(data))
	if err == nil {
		return lines, 0, nil
	}
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	var out []V1Line
	mixedV2Tail := 0
	lineNo := 0
	var invalid error
	for scanner.Scan() {
		lineNo++
		raw := append([]byte(nil), scanner.Bytes()...)
		var rec V1Record
		if jerr := json.Unmarshal(raw, &rec); jerr == nil && rec.Run != "" && rec.Kind != "" {
			out = append(out, V1Line{Number: lineNo, Raw: raw, Record: rec})
			continue
		}
		var probe struct {
			Seq   uint64 `json:"seq"`
			Type  string `json:"type"`
			Hash  string `json:"hash"`
			RunID string `json:"run_id"`
		}
		if jerr := json.Unmarshal(raw, &probe); jerr == nil && probe.Seq > 0 && probe.Type != "" && probe.Hash != "" {
			mixedV2Tail++
			continue
		}
		if invalid == nil {
			invalid = fmt.Errorf("line %d: %w", lineNo, err)
		}
	}
	if serr := scanner.Err(); serr != nil {
		return nil, mixedV2Tail, serr
	}
	if invalid != nil {
		return nil, mixedV2Tail, invalid
	}
	return out, mixedV2Tail, nil
}

func groupV1Lines(lines []V1Line) []runSegment {
	order := make([]string, 0)
	byRun := make(map[string][]V1Line)
	for _, ln := range lines {
		run := ln.Record.Run
		if _, seen := byRun[run]; !seen {
			order = append(order, run)
		}
		byRun[run] = append(byRun[run], ln)
	}
	segs := make([]runSegment, 0, len(order))
	for _, run := range order {
		segs = append(segs, runSegment{run: run, items: byRun[run]})
	}
	return segs
}

func (m *V1Migrator) migrateRun(ctx context.Context, src v1Source, seg runSegment) (*V1RunReport, error) {
	runID := seg.run
	// Cooperatively fence live v2 workers and overlapping migrations. The
	// stable owner is allowed to re-acquire while a previous attempt's lease
	// is still valid, which keeps re-runs reentrant.
	leases := NewLeaseStore(m.j.Root())
	lease, err := leases.Acquire(runID, "v1-migration", 10*time.Minute)
	if err != nil {
		return nil, fmt.Errorf("migration lease for run %s: %w", runID, err)
	}
	defer func() { _ = leases.Release(runID, "v1-migration", lease.Generation) }()

	rr := &V1RunReport{RunID: runID, SourceFile: src.Name, Status: "migrated", Pending: []artifacts.PendingArtifact{}}

	seededDef, g, defHash, err := m.seedDefinition(runID, src)
	if err != nil {
		return rr, err
	}
	rr.DefinitionSeeded = seededDef
	_ = defHash

	existing, err := m.j.Replay(runID)
	if err != nil {
		if errors.Is(err, ErrTruncatedTail) {
			if _, rerr := m.j.RepairTruncatedTail(runID); rerr != nil {
				return rr, rerr
			}
			existing, err = m.j.Replay(runID)
			if err != nil {
				return rr, err
			}
		} else {
			return rr, err
		}
	}
	rr.EventsBefore = len(existing)

	plan := make([]plannedEntry, 0, len(seg.items)*2)
	bindingReports := make([]V1BindingReport, 0)
	pendingRecs := make([]artifacts.PendingArtifact, 0)

	for _, ln := range seg.items {
		if err := ctx.Err(); err != nil {
			return rr, err
		}
		rec := ln.Record
		recHash := sha256Hex(ln.Raw)
		recKey := fmt.Sprintf("v1rec:%s:%d:%s", runID, ln.Number, recHash)
		at := recordTime(rec, m.now)

		recEv := Event{
			RunID:     runID,
			Type:      rec.Kind,
			StepID:    rec.Step,
			AttemptID: rec.Attempt,
			At:        at,
			Data:      m.translateData(rec, g),
			Migrated: &MigrationProvenance{
				Source:     MigrationSourceV1,
				SourceFile: src.Name,
				Line:       ln.Number,
				RecordHash: recHash,
				DedupKey:   recKey,
				EntryKind:  "record",
				RawRecord:  json.RawMessage(ln.Raw),
			},
		}

		if isAttributionRecord(rec.Kind) {
			if claim, ok := parseLegacyClaim(rec.Payload); ok {
				b, pend, verr := m.verifyClaim(runID, ln, claim, g)
				if verr != nil {
					return rr, verr
				}
				switch {
				case pend != nil:
					if err := m.store.SavePending(*pend); err != nil {
						return rr, err
					}
					pendingRecs = append(pendingRecs, *pend)
				case b != nil:
					registered, regErr := m.registerBinding(runID, ln, claim, b)
					if regErr != nil {
						return rr, regErr
					}
					if registered {
						// A previously queued failure for this exact claim is now
						// proven; retire the queue entry.
						_ = m.store.DeletePending(runID, artifacts.PendingID(runID, rec.Step, rec.Attempt, claim.Path))
						restored := false
						if m.cfg.Receipts != nil && rec.Kind == "step_succeeded" && rec.Attempt != "" {
							receipt := model.AttemptRecord{
								ID:        rec.Attempt,
								RunID:     runID,
								StepID:    rec.Step,
								Status:    model.StepSucceeded,
								Binding:   b,
								StartedAt: at,
								EndedAt:   at,
							}
							if rerr := m.cfg.Receipts.RestoreReceipt(receipt); rerr != nil {
								return rr, rerr
							}
							restored = true
						}
						bindingReports = append(bindingReports, V1BindingReport{
							RunID:           runID,
							StepID:          rec.Step,
							AttemptID:       rec.Attempt,
							Path:            b.Path,
							ClaimedDigest:   claim.Digest,
							VerifiedDigest:  b.Digest,
							Size:            b.Size,
							Mode:            b.Mode,
							ReceiptRestored: restored,
						})
						attrKey := "v1attr:" + recKey
						attrEv := Event{
							RunID:     runID,
							Type:      "effect_applied",
							StepID:    rec.Step,
							AttemptID: rec.Attempt,
							At:        at,
							Data:      rawJSON(b),
							Migrated: &MigrationProvenance{
								Source:     MigrationSourceV1,
								SourceFile: src.Name,
								Line:       ln.Number,
								RecordHash: recHash,
								DedupKey:   attrKey,
								EntryKind:  "attribution",
								RawRecord:  json.RawMessage(ln.Raw),
							},
						}
						plan = append(plan, plannedEntry{key: attrKey, event: attrEv, binding: b})
					}
				}
			}
		}
		plan = append(plan, plannedEntry{key: recKey, event: recEv})
	}

	// Reentrancy check: the migrated events already in the journal must be a
	// strict ordered prefix of the rebuilt plan. Any divergence means the
	// source and the journal no longer tell the same story; never rewrite.
	planKeys := make([]string, len(plan))
	for i, pe := range plan {
		planKeys[i] = pe.key
	}
	committedKeys := make([]string, 0, len(existing))
	lastMigratedPos := -1
	for i, ev := range existing {
		if ev.Migrated != nil {
			committedKeys = append(committedKeys, ev.Migrated.DedupKey)
			lastMigratedPos = i
		}
	}
	k := 0
	for k < len(committedKeys) && k < len(planKeys) && committedKeys[k] == planKeys[k] {
		k++
	}
	if k < len(committedKeys) {
		return rr, fmt.Errorf("%w for run %s", ErrMigrationConflict, runID)
	}
	// A partial migration whose chain tip is a native v2 tail cannot be
	// extended with older legacy records in append order. Refuse rather than
	// misorder history; the operator can resolve the mixed tail explicitly.
	if k < len(planKeys) && lastMigratedPos >= 0 && lastMigratedPos != len(existing)-1 {
		return rr, fmt.Errorf("%w for run %s", ErrMigrationMixedTail, runID)
	}

	rr.EntriesSkipped = k
	missing := plan[k:]
	for _, pe := range missing {
		if err := ctx.Err(); err != nil {
			return rr, err
		}
		stored, aerr := m.j.AppendReconstructed(runID, []Event{pe.event})
		if aerr != nil {
			return rr, aerr
		}
		rr.EventsAppended++
		if len(stored) == 1 {
			rr.AppendedSeqs = append(rr.AppendedSeqs, stored[0].Seq)
			if m.cfg.EntryHook != nil {
				if herr := m.cfg.EntryHook(stored[0].Seq, stored[0]); herr != nil {
					return rr, herr
				}
			}
		}
	}

	switch {
	case rr.EventsAppended == 0 && k > 0:
		rr.Status = "already_current"
	case rr.EventsAppended > 0 && k > 0:
		rr.Status = "resumed"
	}
	rr.Bindings = bindingReports
	rr.Pending = pendingRecs

	cp := V1Checkpoint{
		RunID:         runID,
		SourceFile:    src.Name,
		SourceSHA256:  sha256Hex(src.Data),
		MigratedAt:    m.now().UTC(),
		PlanEntries:   len(plan),
		CommittedKeys: planKeys,
		AppendedSeqs:  rr.AppendedSeqs,
		Bindings:      bindingReports,
		Pending:       pendingRecs,
	}
	cpBytes, err := json.MarshalIndent(cp, "", "  ")
	if err != nil {
		return rr, err
	}
	if err := m.j.WriteRunFile(runID, "v1-migration.json", cpBytes); err != nil {
		return rr, err
	}
	rr.Checkpoint = filepath.Join(m.j.RunDir(runID), "v1-migration.json")
	return rr, nil
}

// registerBinding applies the idempotent artifact binding registration and
// reports whether a new/identical binding is in place.
func (m *V1Migrator) registerBinding(runID string, ln V1Line, claim legacyClaim, b *model.Binding) (bool, error) {
	if err := m.store.Register(*b); err != nil {
		if errors.Is(err, artifacts.ErrBindingConflict) {
			p := &artifacts.PendingArtifact{
				ID:             artifacts.PendingID(runID, ln.Record.Step, ln.Record.Attempt, claim.Path),
				RunID:          runID,
				StepID:         ln.Record.Step,
				AttemptID:      ln.Record.Attempt,
				Path:           strings.TrimSpace(claim.Path),
				ClaimedDigest:  strings.TrimSpace(claim.Digest),
				ObservedDigest: b.Digest,
				ObservedSize:   b.Size,
				Reason:         artifacts.PendingReasonBindingConflict,
				Detail:         err.Error(),
				Source:         MigrationSourceV1,
				SourceLine:     ln.Number,
				Status:         artifacts.PendingStatusPending,
				CreatedAt:      m.now().UTC(),
			}
			if serr := m.store.SavePending(*p); serr != nil {
				return false, serr
			}
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func isAttributionRecord(kind string) bool {
	switch kind {
	case "step_succeeded", "effect_applied", "effect_reconciled":
		return true
	default:
		return false
	}
}

type legacyClaim struct {
	Path         string `json:"path"`
	Digest       string `json:"digest"`
	Size         *int64 `json:"size,omitempty"`
	Mode         string `json:"mode,omitempty"`
	Operation    string `json:"operation,omitempty"`
	OriginalSize int64  `json:"original_size,omitempty"`
	OriginalHash string `json:"original_hash,omitempty"`
}

func parseLegacyClaim(raw json.RawMessage) (legacyClaim, bool) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return legacyClaim{}, false
	}
	var c legacyClaim
	if err := json.Unmarshal(raw, &c); err != nil {
		return legacyClaim{}, false
	}
	if strings.TrimSpace(c.Path) == "" && strings.TrimSpace(c.Digest) == "" {
		return legacyClaim{}, false
	}
	return c, true
}

// verifyClaim proves ownership of a legacy artifact claim. It returns a
// binding when proof is sufficient, a pending record when the owner cannot be
// proven, or an error only for storage failures. Nothing is ever deleted.
func (m *V1Migrator) verifyClaim(runID string, ln V1Line, c legacyClaim, g *workflow.Graph) (*model.Binding, *artifacts.PendingArtifact, error) {
	rec := ln.Record
	path := strings.TrimSpace(c.Path)
	claimed := strings.TrimSpace(c.Digest)
	pend := func(reason, detail string) *artifacts.PendingArtifact {
		return &artifacts.PendingArtifact{
			ID:            artifacts.PendingID(runID, rec.Step, rec.Attempt, path),
			RunID:         runID,
			StepID:        rec.Step,
			AttemptID:     rec.Attempt,
			Path:          path,
			ClaimedDigest: claimed,
			Reason:        reason,
			Detail:        detail,
			Source:        MigrationSourceV1,
			SourceLine:    ln.Number,
			Status:        artifacts.PendingStatusPending,
			CreatedAt:     m.now().UTC(),
		}
	}

	if strings.TrimSpace(rec.Step) == "" || strings.TrimSpace(rec.Attempt) == "" {
		return nil, pend(artifacts.PendingReasonMissingIdentity, "legacy success record lacks step and/or attempt identity"), nil
	}
	if path == "" {
		return nil, pend(artifacts.PendingReasonMissingDigest, "artifact claim has no path"), nil
	}
	if claimed == "" {
		return nil, pend(artifacts.PendingReasonMissingDigest, "artifact claim has no digest"), nil
	}

	mode := m.resolveMode(c, rec.Step, g)
	if mode == model.CompensateSemantic {
		b := &model.Binding{
			RunID: runID, StepID: rec.Step, AttemptID: rec.Attempt,
			Path: path, Digest: claimed, Mode: mode,
			CreatedAt: recordTime(rec, m.now),
		}
		if c.Size != nil {
			b.Size = *c.Size
		}
		return b, nil, nil
	}

	abs, err := m.store.Resolve(path)
	if err != nil {
		return nil, pend(artifacts.PendingReasonPathEscape, err.Error()), nil
	}
	info, err := os.Stat(abs)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, pend(artifacts.PendingReasonResourceMissing, "claimed resource is not present under the artifact resource root"), nil
		}
		return nil, pend(artifacts.PendingReasonResourceInvalid, err.Error()), nil
	}
	if info.IsDir() {
		return nil, pend(artifacts.PendingReasonResourceInvalid, "claimed path is a directory, not a resource file"), nil
	}
	digest, size, err := artifacts.DigestFile(abs)
	if err != nil {
		return nil, pend(artifacts.PendingReasonResourceInvalid, err.Error()), nil
	}
	if c.Size != nil && *c.Size != size {
		p := pend(artifacts.PendingReasonSizeMismatch, fmt.Sprintf("claimed size %d does not match observed %d", *c.Size, size))
		p.ObservedDigest, p.ObservedSize = digest, size
		return nil, p, nil
	}
	if !digestMatchesClaim(claimed, digest, m.cfg.StrictDigest) {
		p := pend(artifacts.PendingReasonDigestMismatch, "claimed digest does not match the resource currently on disk")
		p.ObservedDigest, p.ObservedSize = digest, size
		return nil, p, nil
	}

	b := &model.Binding{
		RunID: runID, StepID: rec.Step, AttemptID: rec.Attempt,
		Path: path, Digest: digest, Size: size, Mode: mode,
		CreatedAt: recordTime(rec, m.now),
	}
	if mode == model.CompensateTruncate {
		b.OriginalSize = c.OriginalSize
		b.OriginalHash = c.OriginalHash
	}
	return b, nil, nil
}

func (m *V1Migrator) resolveMode(c legacyClaim, stepID string, g *workflow.Graph) model.CompensationMode {
	switch strings.TrimSpace(c.Mode) {
	case string(model.CompensateDelete):
		return model.CompensateDelete
	case string(model.CompensateTruncate):
		return model.CompensateTruncate
	case string(model.CompensateSemantic):
		return model.CompensateSemantic
	}
	switch strings.TrimSpace(c.Operation) {
	case "write_file":
		return model.CompensateDelete
	case "append_file":
		return model.CompensateTruncate
	case "synthesize":
		return model.CompensateSemantic
	}
	if g != nil {
		if spec, ok := g.Step(stepID); ok {
			switch spec.Operation.Kind {
			case "write_file":
				return model.CompensateDelete
			case "append_file":
				return model.CompensateTruncate
			case "synthesize":
				return model.CompensateSemantic
			}
		}
	}
	if strings.HasPrefix(c.Path, "synthetic://") {
		return model.CompensateSemantic
	}
	if c.OriginalSize > 0 || c.OriginalHash != "" {
		return model.CompensateTruncate
	}
	return model.CompensateDelete
}

// scanOrphans queues resource files that no binding and no legacy claim covers.
func (m *V1Migrator) scanOrphans() ([]artifacts.PendingArtifact, error) {
	root := m.store.ResourceRoot()
	bound, err := m.store.AllBoundResourcePaths()
	if err != nil {
		return nil, err
	}
	allPending, err := m.store.ListAllPending()
	if err != nil {
		return nil, err
	}
	claimed := make(map[string]bool, len(allPending))
	for _, p := range allPending {
		claimed[filepath.ToSlash(filepath.Clean(p.Path))] = true
	}
	var out []artifacts.PendingArtifact
	err = filepath.WalkDir(root, func(abs string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(root, abs)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(filepath.Clean(rel))
		if bound[relSlash] || claimed[relSlash] {
			return nil
		}
		digest, size, err := artifacts.DigestFile(abs)
		if err != nil {
			return err
		}
		p := artifacts.PendingArtifact{
			ID:             artifacts.PendingID("", "", "", relSlash),
			Path:           relSlash,
			ObservedDigest: digest,
			ObservedSize:   size,
			Reason:         artifacts.PendingReasonOrphanResource,
			Detail:         "resource exists without any provable owner in v1 records or v2 bindings",
			Source:         MigrationSourceV1,
			Status:         artifacts.PendingStatusPending,
			CreatedAt:      m.now().UTC(),
		}
		if err := m.store.SavePending(p); err != nil {
			return err
		}
		out = append(out, p)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// seedDefinition makes the run's workflow definition available to the v2
// engine. It never overwrites an existing definition: a supplied seed whose
// hash differs from the stored one is a conflict the operator must resolve.
func (m *V1Migrator) seedDefinition(runID string, src v1Source) (bool, *workflow.Graph, string, error) {
	var candidate model.Definition
	haveCandidate := false
	if d, ok := m.cfg.Definitions[runID]; ok && strings.TrimSpace(d.ID) != "" {
		candidate, haveCandidate = d, true
	}
	if !haveCandidate && m.cfg.DefinitionDir != "" {
		for _, cand := range []string{filepath.Join(m.cfg.DefinitionDir, runID+".json"), filepath.Join(m.cfg.DefinitionDir, safeName(runID)+".json")} {
			if b, err := os.ReadFile(cand); err == nil {
				if json.Unmarshal(b, &candidate) == nil && strings.TrimSpace(candidate.ID) != "" {
					haveCandidate = true
					break
				}
			}
		}
	}
	if !haveCandidate {
		for _, cand := range []string{
			filepath.Join(src.Dir, "definitions", runID+".json"),
			filepath.Join(src.Dir, runID+".definition.json"),
			filepath.Join(src.Dir, runID+".json"),
		} {
			if b, err := os.ReadFile(cand); err == nil {
				if json.Unmarshal(b, &candidate) == nil && strings.TrimSpace(candidate.ID) != "" {
					haveCandidate = true
					break
				}
			}
		}
	}

	// A v2 definition may already exist (migration re-run, or the run was
	// created through the engine). The stored fact wins; a disagreeing seed
	// is reported instead of overwriting history.
	if existing, err := m.j.LoadDefinition(runID); err == nil {
		var stored model.Definition
		if json.Unmarshal(existing, &stored) != nil {
			return false, nil, "", fmt.Errorf("stored definition for run %s is unreadable", runID)
		}
		g, gerr := workflow.Build(stored)
		if gerr != nil {
			return false, nil, "", fmt.Errorf("stored definition for run %s is invalid: %w", runID, gerr)
		}
		_, storedHash, herr := workflow.Snapshot(stored)
		if herr != nil {
			return false, nil, "", herr
		}
		if haveCandidate {
			_, seedHash, serr := workflow.Snapshot(candidate)
			if serr != nil {
				return false, nil, "", fmt.Errorf("seeded definition for run %s is invalid: %w", runID, serr)
			}
			if seedHash != storedHash {
				return false, nil, "", fmt.Errorf("%w: run %s", ErrDefinitionConflict, runID)
			}
		}
		return false, g, storedHash, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, nil, "", err
	}

	if !haveCandidate {
		return false, nil, "", nil
	}
	snapshot, hash, err := workflow.Snapshot(candidate)
	if err != nil {
		return false, nil, "", fmt.Errorf("seeded definition for run %s is invalid: %w", runID, err)
	}
	if err := m.j.SaveDefinition(runID, snapshot); err != nil {
		return false, nil, "", err
	}
	g, err := workflow.Build(candidate)
	if err != nil {
		return true, nil, hash, err
	}
	return true, g, hash, nil
}

func (m *V1Migrator) translateData(rec V1Record, g *workflow.Graph) json.RawMessage {
	if rec.Kind != "run_created" {
		return rec.Payload
	}
	legacy := map[string]any{}
	if len(bytes.TrimSpace(rec.Payload)) > 0 {
		_ = json.Unmarshal(rec.Payload, &legacy)
	}
	defID := firstString(legacy, "definition_id", "definition", "id")
	defHash := ""
	if g != nil {
		_, defHash, _ = workflow.Snapshot(g.Definition)
	}
	out := struct {
		DefinitionID   string `json:"definition_id"`
		DefinitionHash string `json:"definition_hash"`
	}{DefinitionID: defID, DefinitionHash: defHash}
	return rawJSON(out)
}

func recordTime(rec V1Record, now func() time.Time) time.Time {
	if rec.UnixMS > 0 {
		return time.UnixMilli(rec.UnixMS).UTC()
	}
	return now().UTC()
}

func digestMatchesClaim(claimed, actual string, strict bool) bool {
	c := strings.ToLower(strings.TrimSpace(claimed))
	a := strings.ToLower(actual)
	if c == a {
		return true
	}
	if strict || len(c) < 32 || !isLowerHex(c) {
		return false
	}
	// Legacy logs sometimes stored a truncated (128-bit) digest prefix. A
	// prefix of the verified full digest is still strong fingerprint proof;
	// anything shorter or non-hex is not accepted.
	return strings.HasPrefix(a, c)
}

func isLowerHex(s string) bool {
	for _, r := range s {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f')) {
			return false
		}
	}
	return true
}

func firstString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
				return s
			}
		}
	}
	return ""
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func rawJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		// All values passed here are small JSON-safe structs/maps.
		panic(fmt.Sprintf("migration: cannot encode event data: %v", err))
	}
	return b
}
