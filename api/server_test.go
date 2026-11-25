package api

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"opgraph/model"
	"opgraph/scheduler"
)

func TestRunLifecycleOverHTTP(t *testing.T) {
	engine, err := scheduler.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(engine, slog.New(slog.NewTextHandler(io.Discard, nil))).Handler())
	defer server.Close()
	req := createRequest{RunID: "http-1", Execute: true, Definition: model.Definition{ID: "http-demo", Version: 1, Steps: []model.StepSpec{{ID: "write", Operation: model.Operation{Kind: "write_file", Path: "http.txt", Content: "ok"}}}}}
	body, _ := json.Marshal(req)
	resp, err := http.Post(server.URL+"/v1/runs", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("status=%d body=%s", resp.StatusCode, b)
	}
	var state model.RunState
	if err := json.NewDecoder(resp.Body).Decode(&state); err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunCompleted {
		t.Fatalf("status=%s", state.Status)
	}
	resp, err = http.Get(server.URL + "/v1/runs/http-1/artifacts")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d", resp.StatusCode)
	}
}
