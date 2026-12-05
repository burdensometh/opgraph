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

func TestRunReceiptEndpointClassifiesNodes(t *testing.T) {
	engine, err := scheduler.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(engine, slog.New(slog.NewTextHandler(io.Discard, nil))).Handler())
	defer server.Close()

	req := createRequest{RunID: "rcpt-1", Execute: true, Definition: model.Definition{ID: "rcpt-demo", Version: 1, Steps: []model.StepSpec{
		{ID: "write-one", Operation: model.Operation{Kind: "write_file", Path: "one.txt", Content: "ok"}},
		{ID: "synthesize-two", DependsOn: []string{"write-one"}, Operation: model.Operation{Kind: "synthesize", Content: "done"}},
	}}}
	body, _ := json.Marshal(req)
	resp, err := http.Post(server.URL+"/v1/runs", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status=%d", resp.StatusCode)
	}

	for _, path := range []string{"/v1/runs/rcpt-1/receipt", "/v1/runs/rcpt-1/settlement"} {
		got, err := http.Get(server.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		if got.StatusCode != http.StatusOK {
			b, _ := io.ReadAll(got.Body)
			got.Body.Close()
			t.Fatalf("%s status=%d body=%s", path, got.StatusCode, b)
		}
		var receipt model.RunReceipt
		if err := json.NewDecoder(got.Body).Decode(&receipt); err != nil {
			got.Body.Close()
			t.Fatal(err)
		}
		got.Body.Close()
		if receipt.Status != model.RunCompleted {
			t.Fatalf("%s receipt status=%s", path, receipt.Status)
		}
		if len(receipt.Retained) != 2 {
			t.Fatalf("%s retained=%v want [write-one synthesize-two]", path, receipt.Retained)
		}
		if len(receipt.Compensated) != 0 || len(receipt.Skipped) != 0 || len(receipt.Failed) != 0 {
			t.Fatalf("%s unexpected buckets: comp=%v skip=%v failed=%v", path, receipt.Compensated, receipt.Skipped, receipt.Failed)
		}
		verdicts := map[string]string{}
		for _, n := range receipt.Nodes {
			verdicts[n.StepID] = n.Verdict
		}
		if verdicts["write-one"] != model.VerdictRetained || verdicts["synthesize-two"] != model.VerdictRetained {
			t.Fatalf("%s verdicts=%v", path, verdicts)
		}
	}

	// Unknown run still maps to 404.
	resp2, err := http.Get(server.URL + "/v1/runs/missing/receipt")
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusNotFound {
		t.Fatalf("missing receipt status=%d want 404", resp2.StatusCode)
	}
}
