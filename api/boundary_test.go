package api_test

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"opgraph/api"
	"opgraph/scheduler"
)

// TestAPIBoundaryDeclarationAndMarker verifies the JSON protocol accepts
// commit_boundary through the strict request decoder and exposes the durable
// boundary marker via the run state and event stream.
func TestAPIBoundaryDeclarationAndMarker(t *testing.T) {
	engine, err := scheduler.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(api.New(engine, slog.New(slog.NewTextHandler(io.Discard, nil))).Handler())
	defer server.Close()

	body := []byte(`{
		"run_id": "http-boundary-1",
		"execute": true,
		"definition": {
			"id": "http-boundary-demo",
			"version": 1,
			"steps": [
				{"id": "prep", "operation": {"kind": "write_file", "path": "http-b/prep.txt", "content": "prep"}},
				{"id": "gate", "depends_on": ["prep"], "commit_boundary": true,
				 "operation": {"kind": "append_file", "path": "http-b/gate.log", "content": "gate"}},
				{"id": "after", "depends_on": ["gate"], "operation": {"kind": "write_file", "path": "http-b/after.txt", "content": "after"}}
			]
		}
	}`)
	resp, err := http.Post(server.URL+"/v1/runs", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("status=%d body=%s", resp.StatusCode, b)
	}
	var state struct {
		Status              string   `json:"status"`
		CommittedBoundaries []string `json:"committed_boundaries"`
		CommittedSteps      []string `json:"committed_steps"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&state); err != nil {
		t.Fatal(err)
	}
	if state.Status != "completed" {
		t.Fatalf("status=%s", state.Status)
	}
	if len(state.CommittedBoundaries) != 1 || state.CommittedBoundaries[0] != "gate" {
		t.Fatalf("committed_boundaries=%v", state.CommittedBoundaries)
	}
	if len(state.CommittedSteps) != 2 {
		t.Fatalf("committed_steps=%v, want [gate prep]", state.CommittedSteps)
	}

	resp, err = http.Get(server.URL + "/v1/runs/http-boundary-1/events")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("events status=%d", resp.StatusCode)
	}
	var eventsResp struct {
		Items []struct {
			Type   string `json:"type"`
			StepID string `json:"step_id"`
		} `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&eventsResp); err != nil {
		t.Fatal(err)
	}
	markers := 0
	for _, ev := range eventsResp.Items {
		if ev.Type == "boundary_committed" && ev.StepID == "gate" {
			markers++
		}
	}
	if markers != 1 {
		t.Fatalf("boundary markers via API=%d", markers)
	}
}
