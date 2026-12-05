package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"opgraph/api"
	"opgraph/attempts"
	"opgraph/model"
	"opgraph/scheduler"
)

func og19NewAPIServer(t *testing.T, e *scheduler.Engine) *httptest.Server {
	t.Helper()
	if e == nil {
		var err error
		e, err = scheduler.Open(t.TempDir(), nil)
		if err != nil {
			t.Fatal(err)
		}
	}
	srv := httptest.NewServer(api.New(e, slog.New(slog.NewTextHandler(io.Discard, nil))).Handler())
	t.Cleanup(srv.Close)
	return srv
}

func og19Request(t *testing.T, method, url, tenantHeader string, body any) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if tenantHeader != "" {
		req.Header.Set("X-Tenant-ID", tenantHeader)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, data
}

func og19PostRun(t *testing.T, srv *httptest.Server, tenant, runID, path, content string, execute bool) (int, map[string]any) {
	t.Helper()
	body := map[string]any{
		"run_id":  runID,
		"execute": execute,
		"definition": model.Definition{ID: "og19-http", Version: 1, Steps: []model.StepSpec{
			{ID: "write", Operation: model.Operation{Kind: "write_file", Path: path, Content: content}},
		}},
	}
	status, data := og19Request(t, http.MethodPost, srv.URL+"/v1/runs", tenant, body)
	var decoded map[string]any
	_ = json.Unmarshal(data, &decoded)
	return status, decoded
}

func TestOG19HTTPTenantBoundaries(t *testing.T) {
	srv := og19NewAPIServer(t, nil)

	if status, _ := og19PostRun(t, srv, "tenant-a", "alpha", "alpha.txt", "alpha-content", true); status != http.StatusCreated {
		t.Fatalf("create alpha status=%d", status)
	}
	if status, _ := og19PostRun(t, srv, "tenant-b", "beta", "beta.txt", "beta-content", true); status != http.StatusCreated {
		t.Fatalf("create beta status=%d", status)
	}
	// Same run id + same relative path in two tenants.
	if status, _ := og19PostRun(t, srv, "tenant-a", "dup", "same.txt", "one", true); status != http.StatusCreated {
		t.Fatalf("create dup-a status=%d", status)
	}
	if status, _ := og19PostRun(t, srv, "tenant-b", "dup", "same.txt", "two", true); status != http.StatusCreated {
		t.Fatalf("create dup-b status=%d", status)
	}

	// Cross-tenant reads of a distinct run id are 404 and leak nothing.
	if status, data := og19Request(t, http.MethodGet, srv.URL+"/v1/runs/alpha", "tenant-b", nil); status != http.StatusNotFound {
		t.Fatalf("cross-tenant get run status=%d body=%s", status, data)
	}
	if status, data := og19Request(t, http.MethodGet, srv.URL+"/v1/runs/alpha/artifacts", "tenant-b", nil); status != http.StatusNotFound {
		t.Fatalf("cross-tenant artifacts status=%d body=%s", status, data)
	}
	if status, _ := og19Request(t, http.MethodGet, srv.URL+"/v1/runs/alpha/events", "tenant-b", nil); status != http.StatusNotFound {
		t.Fatalf("cross-tenant events status=%d", status)
	}
	if status, _ := og19Request(t, http.MethodGet, srv.URL+"/v1/runs/alpha/compensations", "tenant-b", nil); status != http.StatusNotFound {
		t.Fatalf("cross-tenant compensations status=%d", status)
	}

	// Colliding run id resolves to each tenant's own state and digest.
	status, data := og19Request(t, http.MethodGet, srv.URL+"/v1/runs/dup/artifacts", "tenant-a", nil)
	if status != http.StatusOK {
		t.Fatalf("dup artifacts a status=%d", status)
	}
	var listA struct {
		Items []model.Binding `json:"items"`
	}
	if err := json.Unmarshal(data, &listA); err != nil || len(listA.Items) != 1 || listA.Items[0].TenantID != "tenant-a" {
		t.Fatalf("tenant-a dup bindings: %s err=%v", data, err)
	}
	status, data = og19Request(t, http.MethodGet, srv.URL+"/v1/runs/dup/artifacts", "tenant-b", nil)
	var listB struct {
		Items []model.Binding `json:"items"`
	}
	if err := json.Unmarshal(data, &listB); err != nil || len(listB.Items) != 1 || listB.Items[0].TenantID != "tenant-b" || listB.Items[0].Digest == listA.Items[0].Digest {
		t.Fatalf("tenant-b dup bindings: %s err=%v", data, err)
	}

	// Tenant supplied in the JSON body and as a query parameter is honoured.
	body := map[string]any{
		"tenant_id": "body-tenant", "run_id": "bodyrun", "execute": true,
		"definition": model.Definition{ID: "og19-body", Version: 1, Steps: []model.StepSpec{
			{ID: "write", Operation: model.Operation{Kind: "write_file", Path: "b.txt", Content: "body"}},
		}},
	}
	if status, data := og19Request(t, http.MethodPost, srv.URL+"/v1/runs", "", body); status != http.StatusCreated {
		t.Fatalf("body tenant create status=%d body=%s", status, data)
	}
	if status, _ := og19Request(t, http.MethodGet, srv.URL+"/v1/runs/bodyrun?tenant_id=body-tenant", "", nil); status != http.StatusOK {
		t.Fatalf("query tenant get status=%d", status)
	}
	if status, _ := og19Request(t, http.MethodGet, srv.URL+"/v1/runs/bodyrun?tenant=body-tenant", "", nil); status != http.StatusOK {
		t.Fatalf("query tenant alias artifacts status=%d", status)
	}
	// Action endpoints honor a tenant marker carried in the JSON body even with
	// no tenant header/query. The run exists only in body-tenant, so ignoring
	// the body would yield 404 from the default scope.
	if status, data := og19Request(t, http.MethodPost, srv.URL+"/v1/runs/bodyrun/execute", "", map[string]string{"tenant_id": "body-tenant"}); status != http.StatusOK {
		t.Fatalf("body-tenant execute status=%d body=%s", status, data)
	}
	if status, _ := og19Request(t, http.MethodPost, srv.URL+"/v1/runs/bodyrun/resume", "", map[string]string{"tenant": "body-tenant"}); status != http.StatusOK {
		t.Fatalf("body-tenant resume alias status=%d", status)
	}
	if status, _ := og19Request(t, http.MethodGet, srv.URL+"/v1/runs/bodyrun?tenant_id=other", "", nil); status != http.StatusNotFound {
		t.Fatalf("wrong query tenant status=%d", status)
	}

	// The X-Tenant header alias is accepted too.
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/runs/beta", nil)
	req.Header.Set("X-Tenant", "tenant-b")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("X-Tenant alias status=%d", resp.StatusCode)
	}
}

func TestOG19HTTPCloneTenantBoundary(t *testing.T) {
	srv := og19NewAPIServer(t, nil)
	if status, _ := og19PostRun(t, srv, "tenant-a", "src", "src.txt", "source", true); status != http.StatusCreated {
		t.Fatalf("source create status=%d", status)
	}
	// Own-tenant clone creates an independent pending run (definition copied).
	body := map[string]any{"new_run_id": "cpy"}
	status, data := og19Request(t, http.MethodPost, srv.URL+"/v1/runs/src/clone", "tenant-a", body)
	if status != http.StatusCreated {
		t.Fatalf("clone status=%d body=%s", status, data)
	}
	var cloned model.RunState
	if err := json.Unmarshal(data, &cloned); err != nil || cloned.TenantID != "tenant-a" || cloned.Status != model.RunPending {
		t.Fatalf("clone response: %s err=%v", data, err)
	}
	// Cross-tenant clone reference rejected.
	status, data = og19Request(t, http.MethodPost, srv.URL+"/v1/runs/src/clone", "tenant-b", map[string]any{"new_run_id": "stolen"})
	if status != http.StatusNotFound {
		t.Fatalf("cross-tenant clone status=%d body=%s", status, data)
	}
	// Tenant-in-path alias route works.
	status, data = og19Request(t, http.MethodPost, srv.URL+"/v1/tenants/tenant-a/runs/src/clone", "", map[string]any{"new_run_id": "pathcpy"})
	if status != http.StatusCreated {
		t.Fatalf("path clone status=%d body=%s", status, data)
	}
	// Missing destination id is a client error.
	status, _ = og19Request(t, http.MethodPost, srv.URL+"/v1/runs/src/clone", "tenant-a", map[string]any{})
	if status != http.StatusBadRequest {
		t.Fatalf("clone without new id status=%d", status)
	}
}

// og19HTTPMutatingFault forces the manual-resolution path for the HTTP confirm
// test by changing tenant-a's artifact before compensation runs.
type og19HTTPMutatingFault struct{ root string }

func (f *og19HTTPMutatingFault) Check(runID, stepID string, point attempts.FaultPoint) error {
	if runID == "manual" && stepID == "publish" && point == attempts.BeforeEffect {
		p := filepath.Join(f.root, "artifacts", "resources", "tenants", "tenant-a", "manual.txt")
		_ = os.WriteFile(p, []byte("changed"), 0o644)
		return errors.New("og19 http injected failure")
	}
	return nil
}

func TestOG19HTTPManualConfirmTenantReValidation(t *testing.T) {
	root := t.TempDir()
	e, err := scheduler.Open(root, &og19HTTPMutatingFault{root: root})
	if err != nil {
		t.Fatal(err)
	}
	def := model.Definition{ID: "og19-http-manual", Version: 1, Steps: []model.StepSpec{
		{ID: "prepare", Operation: model.Operation{Kind: "write_file", Path: "manual.txt", Content: "original"}},
		{ID: "publish", DependsOn: []string{"prepare"}, Operation: model.Operation{Kind: "write_file", Path: "other.txt", Content: "x"}},
	}}
	if _, err := e.CreateRunTenant("tenant-a", "manual", def); err != nil {
		t.Fatal(err)
	}
	state, err := e.RunTenant(context.Background(), "tenant-a", "manual")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != model.RunManual {
		t.Fatalf("setup status=%s", state.Status)
	}
	srv := og19NewAPIServer(t, e)

	// Cross-tenant confirmation is rejected before effect.
	status, data := og19Request(t, http.MethodPost, srv.URL+"/v1/runs/manual/manual-confirm", "tenant-b", map[string]any{"step_id": "prepare"})
	if status != http.StatusNotFound {
		t.Fatalf("cross-tenant confirm status=%d body=%s", status, data)
	}
	// Wrong attempt reference is forbidden (403 via cross-tenant sentinel).
	status, data = og19Request(t, http.MethodPost, srv.URL+"/v1/runs/manual/confirm", "tenant-a", map[string]any{
		"step_id": "prepare", "attempt_id": "og19-wrong-attempt",
	})
	if status != http.StatusForbidden {
		t.Fatalf("foreign attempt confirm status=%d body=%s", status, data)
	}
	// Owner confirmation through the hyphenated route succeeds.
	status, data = og19Request(t, http.MethodPost, srv.URL+"/v1/runs/manual/manual-confirm", "tenant-a", map[string]any{"step_id": "prepare"})
	if status != http.StatusOK {
		t.Fatalf("owner confirm status=%d body=%s", status, data)
	}
	var confirmed model.RunState
	if err := json.Unmarshal(data, &confirmed); err != nil || confirmed.Status != model.RunCompensated {
		t.Fatalf("confirm response: %s err=%v", data, err)
	}
	// Repeat confirmation conflicts.
	status, _ = og19Request(t, http.MethodPost, srv.URL+"/v1/runs/manual/manual-confirm", "tenant-a", map[string]any{"step_id": "prepare"})
	if status != http.StatusConflict {
		t.Fatalf("repeat confirm status=%d", status)
	}
}
