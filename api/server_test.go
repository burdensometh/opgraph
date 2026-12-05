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

func ticketDefinition() model.Definition {
	return model.Definition{ID: "http-ticket-demo", Version: 1, Steps: []model.StepSpec{
		{ID: "report", Operation: model.Operation{Kind: "synthesize", Content: "board-report"}, Confirmation: &model.ConfirmationPolicy{SuggestedAction: "purge the report", ConfirmationCondition: "finance confirms", TTLSeconds: 3600}},
		{ID: "first", DependsOn: []string{"report"}, Operation: model.Operation{Kind: "write_file", Path: "same.txt", Content: "one"}},
		{ID: "dupe", DependsOn: []string{"first"}, Operation: model.Operation{Kind: "write_file", Path: "same.txt", Content: "two"}},
	}}
}

func postJSON(t *testing.T, url string, payload any) *http.Response {
	t.Helper()
	body, _ := json.Marshal(payload)
	resp, err := http.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func startRun(t *testing.T, server *httptest.Server, runID string) {
	t.Helper()
	resp := postJSON(t, server.URL+"/v1/runs", createRequest{RunID: runID, Execute: true, Definition: ticketDefinition()})
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("status=%d body=%s", resp.StatusCode, b)
	}
	var state model.RunState
	if err := json.NewDecoder(resp.Body).Decode(&state); err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunManual {
		t.Fatalf("status=%s, want manual_resolution", state.Status)
	}
}

func listTickets(t *testing.T, server *httptest.Server, runID string) []model.ManualTicket {
	t.Helper()
	resp, err := http.Get(server.URL + "/v1/runs/" + runID + "/tickets")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	var payload struct {
		Items []model.ManualTicket `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	return payload.Items
}

func TestTicketLifecycleOverHTTP(t *testing.T) {
	engine, err := scheduler.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(engine, slog.New(slog.NewTextHandler(io.Discard, nil))).Handler())
	defer server.Close()
	startRun(t, server, "http-manual")

	items := listTickets(t, server, "http-manual")
	if len(items) != 1 {
		t.Fatalf("tickets=%d", len(items))
	}
	ticket := items[0]
	if ticket.Status != model.TicketOpen || ticket.Version != 1 || ticket.OriginalEffect.Digest == "" || ticket.SuggestedAction != "purge the report" || ticket.ConfirmationCondition != "finance confirms" {
		t.Fatalf("ticket=%#v", ticket)
	}

	resp := postJSON(t, server.URL+"/v1/runs/http-manual/tickets/"+ticket.ID+"/confirm", confirmTicketRequest{Version: 9, ConfirmedBy: "ops-jane"})
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("stale version status=%d", resp.StatusCode)
	}
	resp = postJSON(t, server.URL+"/v1/runs/http-manual/tickets/"+ticket.ID+"/confirm", confirmTicketRequest{Version: 1})
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("missing confirmer status=%d", resp.StatusCode)
	}

	resp = postJSON(t, server.URL+"/v1/runs/http-manual/tickets/"+ticket.ID+"/reissue", reissueTicketRequest{SuggestedAction: "purge and re-key"})
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("reissue status=%d body=%s", resp.StatusCode, b)
	}
	var reissued model.ManualTicket
	if err := json.NewDecoder(resp.Body).Decode(&reissued); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if reissued.Version != 2 {
		t.Fatalf("version=%d", reissued.Version)
	}
	resp = postJSON(t, server.URL+"/v1/runs/http-manual/tickets/"+ticket.ID+"/confirm", confirmTicketRequest{Version: 1, ConfirmedBy: "ops-jane"})
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("pre-reissue version status=%d", resp.StatusCode)
	}

	resp = postJSON(t, server.URL+"/v1/runs/http-manual/tickets/"+ticket.ID+"/confirm", confirmTicketRequest{Version: 2, ConfirmedBy: "ops-jane", Note: "purged"})
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("confirm status=%d body=%s", resp.StatusCode, b)
	}
	var state model.RunState
	if err := json.NewDecoder(resp.Body).Decode(&state); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if state.Status != model.RunCompensated {
		t.Fatalf("status=%s", state.Status)
	}
}

func TestTicketRejectionOverHTTPKeepsTerminalState(t *testing.T) {
	engine, err := scheduler.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(engine, slog.New(slog.NewTextHandler(io.Discard, nil))).Handler())
	defer server.Close()
	startRun(t, server, "http-reject")

	items := listTickets(t, server, "http-reject")
	if len(items) != 1 {
		t.Fatalf("tickets=%d", len(items))
	}
	ticket := items[0]
	resp := postJSON(t, server.URL+"/v1/runs/http-reject/tickets/"+ticket.ID+"/reject", rejectTicketRequest{Version: 1, RejectedBy: "ops-bob"})
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("missing reason status=%d", resp.StatusCode)
	}
	resp = postJSON(t, server.URL+"/v1/runs/http-reject/tickets/"+ticket.ID+"/reject", rejectTicketRequest{Version: 1, RejectedBy: "ops-bob", Reason: "business keeps the report"})
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("reject status=%d body=%s", resp.StatusCode, b)
	}
	var state model.RunState
	if err := json.NewDecoder(resp.Body).Decode(&state); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if state.Status != model.RunFailed || state.TerminalReason == "" {
		t.Fatalf("run=%s reason=%q", state.Status, state.TerminalReason)
	}
	resp = postJSON(t, server.URL+"/v1/runs/http-reject/tickets/"+ticket.ID+"/confirm", confirmTicketRequest{Version: 1, ConfirmedBy: "ops-jane"})
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("confirm after reject status=%d", resp.StatusCode)
	}
}
