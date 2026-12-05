package scheduler

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"opgraph/attempts"
	"opgraph/model"
	"opgraph/recovery"
)

// blockingFaults blocks an attempt at the before-effect point until released,
// letting a test supersede the lease while the run is mid-flight.
type blockingFaults struct {
	runID   string
	stepID  string
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newBlockingFaults(runID, stepID string) *blockingFaults {
	return &blockingFaults{runID: runID, stepID: stepID, entered: make(chan struct{}), release: make(chan struct{})}
}

func (b *blockingFaults) Check(runID, stepID string, point attempts.FaultPoint) error {
	if runID == b.runID && stepID == b.stepID && point == attempts.BeforeEffect {
		b.once.Do(func() { close(b.entered) })
		<-b.release
	}
	return nil
}

func fencedEngine(t *testing.T, faults attempts.FaultInjector, ttl, renew time.Duration, now func() time.Time) *Engine {
	t.Helper()
	opts := []EngineOption{withClock(now)}
	if ttl > 0 {
		opts = append(opts, WithLeaseTTL(ttl))
	}
	if renew > 0 {
		opts = append(opts, WithRenewInterval(renew))
	}
	engine, err := Open(t.TempDir(), faults, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return engine
}

// TestSupersededHolderStopsAndCannotWriteTerminalState is the core fencing
// scenario: worker A's lease expires mid-run, worker B takes over a higher
// generation, and when A resumes it must stop without dispatching or writing
// any terminal event.
func TestSupersededHolderStopsAndCannotWriteTerminalState(t *testing.T) {
	clock := &testClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	ttl := 100 * time.Millisecond
	faults := newBlockingFaults("r-fence", "prepare")
	engine := fencedEngine(t, faults, ttl, time.Hour, clock.now)

	def := demoDefinition()
	if _, err := engine.CreateRun("r-fence", def); err != nil {
		t.Fatal(err)
	}
	runErr := make(chan error, 1)
	go func() {
		_, err := engine.Run(context.Background(), "r-fence")
		runErr <- err
	}()
	<-faults.entered

	// Expire A's lease and let worker B take over generation 2.
	clock.advance(ttl + time.Second)
	leaseB, err := engine.leases.Acquire("r-fence", "worker-b", time.Minute)
	if err != nil {
		t.Fatalf("worker B acquire: %v", err)
	}
	if leaseB.Generation != 2 {
		t.Fatalf("generation=%d", leaseB.Generation)
	}

	// Release A: the dispatch gate must fence it before any effect runs.
	close(faults.release)
	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("fenced run should return state, not error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("worker A did not stop after being superseded")
	}

	events, err := engine.Events("r-fence")
	if err != nil {
		t.Fatal(err)
	}
	// Monotonic-by-sequence check: once a generation-2 event exists, no
	// generation-1 event may follow it. Events A legitimately wrote before the
	// takeover remain; everything after it must belong to the new holder.
	sawNewer := false
	for _, e := range events {
		if e.Generation >= leaseB.Generation {
			sawNewer = true
		}
		if sawNewer && e.Generation != 0 && e.Generation < leaseB.Generation {
			t.Fatalf("stale generation %d event %s follows a newer event (seq=%d)", e.Generation, e.Type, e.Seq)
		}
		if e.Type == "run_completed" || e.Type == "run_compensated" || e.Type == "run_failed" {
			t.Fatalf("superseded holder wrote terminal event %s", e.Type)
		}
	}
	if err := engine.VerifyFences("r-fence"); err != nil {
		t.Fatalf("fence audit: %v", err)
	}
	state, err := engine.State("r-fence")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status == model.RunCompleted {
		t.Fatal("run must not be completed by the superseded holder")
	}

	// Worker B's own gen-2 lease then expires before the resume session starts;
	// the resumer takes over generation 3 and drives the run to completion.
	clock.advance(time.Minute + time.Second)
	state, err = engine.Resume(context.Background(), "r-fence")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	events, _ = engine.Events("r-fence")
	last := events[len(events)-1]
	if last.Type != "run_completed" || last.Generation != 3 || last.LeaseOwner == "" {
		t.Fatalf("terminal event not owned by the resuming generation: %#v", last)
	}
	if err := engine.VerifyFences("r-fence"); err != nil {
		t.Fatalf("fence audit after resume: %v", err)
	}
}

// TestRenewalKeepsLongRunUnderSingleGeneration proves the renewer extends the
// lease so a live holder keeps its generation and no takeover is possible.
func TestRenewalKeepsLongRunUnderSingleGeneration(t *testing.T) {
	ttl := 120 * time.Millisecond
	renew := 25 * time.Millisecond
	faults := newBlockingFaults("r-renew", "prepare")
	engine := fencedEngine(t, faults, ttl, renew, time.Now)

	if _, err := engine.CreateRun("r-renew", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	runErr := make(chan error, 1)
	go func() {
		_, err := engine.Run(context.Background(), "r-renew")
		runErr <- err
	}()
	<-faults.entered
	// Wait long enough that at least one renewal cycle must have happened; a
	// non-renewed lease would already be expired.
	time.Sleep(ttl + 2*renew)
	lease, err := engine.leases.Current("r-renew")
	if err != nil {
		t.Fatal(err)
	}
	if lease.Generation != 1 || lease.Released {
		t.Fatalf("lease disturbed during healthy run: %#v", lease)
	}
	if _, err := engine.leases.Acquire("r-renew", "worker-b", time.Minute); !errors.Is(err, recovery.ErrLeaseHeld) {
		t.Fatalf("takeover during healthy run: %v", err)
	}
	close(faults.release)
	if err := <-runErr; err != nil {
		t.Fatalf("renewed run: %v", err)
	}
	state, err := engine.State("r-renew")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	events, _ := engine.Events("r-renew")
	for _, e := range events[1:] {
		if e.Generation != 1 {
			t.Fatalf("generation changed despite renewal: %#v", e)
		}
	}
}

// TestEveryEffectAndReceiptCarriesFenceProvenance checks the durable evidence:
// attempt receipts, artifact bindings and compensation receipts all record the
// generation that authorized them.
func TestEveryEffectAndReceiptCarriesFenceProvenance(t *testing.T) {
	engine := fencedEngine(t,
		attempts.NewScriptedFaults(map[string]int{"r-prov/publish/before_effect": 1}),
		time.Minute, time.Hour, time.Now)
	if _, err := engine.CreateRun("r-prov", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	state, err := engine.Run(context.Background(), "r-prov")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompensated {
		t.Fatalf("status=%s", state.Status)
	}
	bindings, err := engine.Bindings("r-prov")
	if err != nil {
		t.Fatal(err)
	}
	if len(bindings) == 0 {
		t.Fatal("no bindings")
	}
	for _, b := range bindings {
		if b.LeaseGeneration == 0 || b.LeaseOwner == "" {
			t.Fatalf("binding lacks fence provenance: %#v", b)
		}
	}
	receipts, err := engine.CompensationReceipts("r-prov")
	if err != nil {
		t.Fatal(err)
	}
	if len(receipts) == 0 {
		t.Fatal("no compensation receipts")
	}
	for _, r := range receipts {
		if r.LeaseGeneration == 0 || r.LeaseOwner == "" {
			t.Fatalf("receipt lacks fence provenance: %#v", r)
		}
	}
	events, err := engine.Events("r-prov")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range events[1:] {
		if e.Generation == 0 || e.LeaseOwner == "" {
			t.Fatalf("event lacks fence provenance: %#v", e)
		}
	}
	if err := engine.VerifyFences("r-prov"); err != nil {
		t.Fatalf("fence audit: %v", err)
	}
}

// TestResumeAfterEffectUsesNewGenerationAndDoesNotRepeatEffect combines the
// after-effect crash scenario with generation fencing: reconciliation must run
// under the resumer's generation and the physical effect happens exactly once.
func TestResumeAfterEffectUsesNewGenerationAndDoesNotRepeatEffect(t *testing.T) {
	clock := &testClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	engine := fencedEngine(t,
		attempts.NewScriptedFaults(map[string]int{"r-rec/prepare/after_effect": 1}),
		time.Minute, time.Hour, clock.now)
	if _, err := engine.CreateRun("r-rec", demoDefinition()); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Run(context.Background(), "r-rec"); err != nil {
		t.Fatal(err)
	}
	// Simulate the original worker's lease expiring before resume.
	clock.advance(time.Hour)
	state, err := engine.Resume(context.Background(), "r-rec")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	events, _ := engine.Events("r-rec")
	var reconciled *recovery.Event
	for i := range events {
		if events[i].Type == "effect_reconciled" {
			reconciled = &events[i]
		}
	}
	if reconciled == nil {
		t.Fatal("expected effect_reconciled event")
	}
	if reconciled.Generation != 2 {
		t.Fatalf("reconciliation generation=%d, want 2", reconciled.Generation)
	}
	// Exactly one effect: the receipt remains the original attempt, the file
	// content is unchanged from a single write.
	got, err := os.ReadFile(filepath.Join(engine.root, "artifacts", "resources", "prepared.txt"))
	if err != nil || string(got) != "ready" {
		t.Fatalf("effect repeated or missing: %q %v", got, err)
	}
}

type testClock struct{ t time.Time }

func (c *testClock) now() time.Time          { return c.t }
func (c *testClock) advance(d time.Duration) { c.t = c.t.Add(d) }
