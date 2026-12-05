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

func TestOutputAndInputEndpointsExplainRevisions(t *testing.T) {
	engine, err := scheduler.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(engine, slog.New(slog.NewTextHandler(io.Discard, nil))).Handler())
	defer server.Close()
	def := model.Definition{ID: "typed-http", Version: 1, Steps: []model.StepSpec{
		{ID: "prepare", Operation: model.Operation{Kind: "write_file", Path: "p.txt", Content: "abc"}, Outputs: []model.OutputSpec{{Name: "path", Type: "string", ValueFrom: "path"}}},
		{ID: "consume", DependsOn: []string{"prepare"}, Operation: model.Operation{Kind: "write_file", Path: "c.txt", Content: "from ${prepare.path}"}},
	}}
	body, _ := json.Marshal(createRequest{RunID: "http-2", Execute: true, Definition: def})
	resp, err := http.Post(server.URL+"/v1/runs", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("status=%d body=%s", resp.StatusCode, b)
	}
	for _, path := range []string{"/v1/runs/http-2/outputs", "/v1/runs/http-2/inputs"} {
		got, err := http.Get(server.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		if got.StatusCode != http.StatusOK {
			t.Fatalf("%s status=%d", path, got.StatusCode)
		}
		var envelope struct {
			Count int `json:"count"`
		}
		if err := json.NewDecoder(got.Body).Decode(&envelope); err != nil {
			t.Fatal(err)
		}
		got.Body.Close()
		if envelope.Count == 0 {
			t.Fatalf("%s returned no items", path)
		}
	}
}

func TestCreateRejectsCrossRunReference(t *testing.T) {
	engine, err := scheduler.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(engine, slog.New(slog.NewTextHandler(io.Discard, nil))).Handler())
	defer server.Close()
	def := model.Definition{ID: "cross", Version: 1, Steps: []model.StepSpec{
		{ID: "a", Operation: model.Operation{Kind: "write_file", Path: "a.txt", Content: "x"}, Outputs: []model.OutputSpec{{Name: "path", Type: "string", ValueFrom: "path"}}},
		{ID: "b", DependsOn: []string{"a"}, Operation: model.Operation{Kind: "write_file", Path: "${other.a.path}", Content: "y"}},
	}}
	body, _ := json.Marshal(createRequest{RunID: "http-3", Definition: def})
	resp, err := http.Post(server.URL+"/v1/runs", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 for cross-run reference, got %d", resp.StatusCode)
	}
}
