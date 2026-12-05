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

func TestDefinitionPublishAndRunMigrationOverHTTP(t *testing.T) {
	engine, err := scheduler.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(engine, slog.New(slog.NewTextHandler(io.Discard, nil))).Handler())
	defer server.Close()

	v1 := model.Definition{ID: "svc", Version: 1, Steps: []model.StepSpec{
		{ID: "old", Operation: model.Operation{Kind: "synthesize", Content: "a"}},
	}}
	body, _ := json.Marshal(publishRequest{Definition: v1})
	resp, err := http.Post(server.URL+"/v1/definitions", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("publish status=%d", resp.StatusCode)
	}

	// Create the run but do not execute it, so it stays in flight.
	createBody, _ := json.Marshal(createRequest{RunID: "http-mig", Definition: v1})
	resp, err = http.Post(server.URL+"/v1/runs", "application/json", bytes.NewReader(createBody))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status=%d", resp.StatusCode)
	}

	v2 := model.Definition{ID: "svc", Version: 2, Steps: []model.StepSpec{
		{ID: "renamed", Operation: model.Operation{Kind: "synthesize", Content: "a"}},
	}}
	migBody, _ := json.Marshal(migrateRequest{
		Definition: v2,
		Revision:   model.RevisionMap{FromVersion: 1, ToVersion: 2, Steps: map[string]string{"old": "renamed"}},
	})
	resp, err = http.Post(server.URL+"/v1/runs/http-mig/migrations", "application/json", bytes.NewReader(migBody))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("migrate status=%d body=%s", resp.StatusCode, b)
	}
	var state model.RunState
	if err := json.NewDecoder(resp.Body).Decode(&state); err != nil {
		t.Fatal(err)
	}
	if state.DefinitionVersion != 2 {
		t.Fatalf("active version=%d", state.DefinitionVersion)
	}
	if _, ok := state.Steps["renamed"]; !ok {
		t.Fatalf("renamed step missing: %v", state.Steps)
	}

	// The definition trace exposes both revisions.
	resp, err = http.Get(server.URL + "/v1/runs/http-mig/definitions")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("trace status=%d", resp.StatusCode)
	}
	var trace struct {
		Items []model.Definition `json:"items"`
		Count int                `json:"count"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&trace); err != nil {
		t.Fatal(err)
	}
	if trace.Count != 2 || trace.Items[0].Version != 1 || trace.Items[1].Version != 2 {
		t.Fatalf("trace=%+v", trace)
	}
}

func TestIncompatibleMigrationReturnsConflictOverHTTP(t *testing.T) {
	engine, err := scheduler.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(engine, slog.New(slog.NewTextHandler(io.Discard, nil))).Handler())
	defer server.Close()

	v1 := model.Definition{ID: "svc", Version: 1, Steps: []model.StepSpec{
		{ID: "step", Operation: model.Operation{Kind: "write_file", Path: "f.txt", Content: "x"}},
	}}
	createBody, _ := json.Marshal(createRequest{RunID: "http-bad", Execute: true, Definition: v1})
	resp, err := http.Post(server.URL+"/v1/runs", "application/json", bytes.NewReader(createBody))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	// Terminal run -> conflict.
	v2 := model.Definition{ID: "svc", Version: 2, Steps: []model.StepSpec{
		{ID: "step", Operation: model.Operation{Kind: "write_file", Path: "f.txt", Content: "x"}},
	}}
	migBody, _ := json.Marshal(migrateRequest{Definition: v2, Revision: model.RevisionMap{FromVersion: 1, ToVersion: 2}})
	resp, err = http.Post(server.URL+"/v1/runs/http-bad/migrations", "application/json", bytes.NewReader(migBody))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 409 conflict, got %d body=%s", resp.StatusCode, b)
	}
}
