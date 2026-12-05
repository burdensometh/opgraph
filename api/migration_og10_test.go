package api

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"opgraph/model"
	"opgraph/recovery"
	"opgraph/scheduler"
)

func og10APISHA(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// TestOG10HTTPMigrateEndpoint drives migration and the pending queue over HTTP.
func TestOG10HTTPMigrateEndpoint(t *testing.T) {
	root := t.TempDir()
	engine, err := scheduler.Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(engine, slog.New(slog.NewTextHandler(io.Discard, nil))).Handler())
	defer server.Close()

	// One provable artifact and one unprovable claim in the same legacy run.
	resOK := filepath.Join(root, "artifacts", "resources", "api", "ok.txt")
	if err := os.MkdirAll(filepath.Dir(resOK), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(resOK, []byte("api-ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	legacyPath := filepath.Join(root, "legacy", "api-run.jsonl")
	if err := os.MkdirAll(filepath.Dir(legacyPath), 0o755); err != nil {
		t.Fatal(err)
	}
	records := []recovery.V1Record{
		{Run: "api-run", Kind: "run_created", UnixMS: 1704067200000, Payload: []byte(`{"definition":"api-def","version":1}`)},
		{Run: "api-run", Kind: "step_succeeded", Step: "ok", Attempt: "api-ok-1", UnixMS: 1704067201000,
			Payload: []byte(`{"path":"api/ok.txt","digest":"` + og10APISHA("api-ok") + `"}`)},
		{Run: "api-run", Kind: "step_succeeded", Step: "lost", Attempt: "api-lost-1", UnixMS: 1704067202000,
			Payload: []byte(`{"path":"api/lost.txt","digest":"` + og10APISHA("missing") + `"}`)},
	}
	f, err := os.Create(legacyPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := recovery.EncodeV1(f, records); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	def := model.Definition{ID: "api-def", Version: 1, Steps: []model.StepSpec{
		{ID: "ok", Operation: model.Operation{Kind: "write_file", Path: "api/ok.txt", Content: "api-ok"}},
		{ID: "lost", Operation: model.Operation{Kind: "write_file", Path: "api/lost.txt", Content: "lost"}},
	}}
	body, _ := json.Marshal(map[string]any{
		"path":        legacyPath,
		"definitions": map[string]model.Definition{"api-run": def},
	})
	resp, err := http.Post(server.URL+"/v1/migrate", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("migrate status=%d body=%s", resp.StatusCode, b)
	}
	var report recovery.V1MigrationReport
	if err := json.NewDecoder(resp.Body).Decode(&report); err != nil {
		t.Fatal(err)
	}
	if report.Totals.Bindings != 1 || report.Totals.Pending != 1 {
		t.Fatalf("report totals wrong: %+v", report.Totals)
	}

	// Artifacts endpoint shows the proven binding.
	resp2, err := http.Get(server.URL + "/v1/runs/api-run/artifacts")
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	var artResp struct {
		Items []model.Binding `json:"items"`
		Count int             `json:"count"`
	}
	if err := json.NewDecoder(resp2.Body).Decode(&artResp); err != nil {
		t.Fatal(err)
	}
	if artResp.Count != 1 || artResp.Items[0].AttemptID != "api-ok-1" {
		t.Fatalf("artifacts response wrong: %+v", artResp)
	}

	// Pending endpoint exposes the unprovable resource.
	resp3, err := http.Get(server.URL + "/v1/runs/api-run/pending")
	if err != nil {
		t.Fatal(err)
	}
	defer resp3.Body.Close()
	if resp3.StatusCode != http.StatusOK {
		t.Fatalf("pending status=%d", resp3.StatusCode)
	}
	var pendResp struct {
		Items []artifactsPendingProbe `json:"items"`
		Count int                     `json:"count"`
	}
	if err := json.NewDecoder(resp3.Body).Decode(&pendResp); err != nil {
		t.Fatal(err)
	}
	if pendResp.Count != 1 || pendResp.Items[0].Reason != "resource_missing" {
		t.Fatalf("pending response wrong: %+v", pendResp)
	}

	// Missing path is a 400.
	bad, _ := http.Post(server.URL+"/v1/migrate", "application/json", bytes.NewReader([]byte(`{}`)))
	if bad.StatusCode != http.StatusBadRequest {
		t.Fatalf("empty path status=%d want 400", bad.StatusCode)
	}
}

type artifactsPendingProbe struct {
	Reason string `json:"reason"`
	Path   string `json:"path"`
	Status string `json:"status"`
}
