package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"opgraph/model"
	"opgraph/recovery"
	"opgraph/scheduler"
)

type Server struct {
	engine *scheduler.Engine
	logger *slog.Logger
	mux    *http.ServeMux
}

type tenantPathKey struct{}
type tenantBodyKey struct{}

func New(engine *scheduler.Engine, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	s := &Server{engine: engine, logger: logger, mux: http.NewServeMux()}
	s.mux.HandleFunc("GET /healthz", s.health)

	// Tenant-bound run protocol. Tenant identity is accepted from the
	// X-Tenant-ID/X-Tenant headers, a tenant_id/tenant JSON field, a
	// tenant_id/tenant query parameter, or the /v1/tenants/{tenant}/... path
	// aliases. Requests without any tenant marker operate in the default
	// tenant, preserving the original single-tenant behaviour.
	s.mux.HandleFunc("POST /v1/runs", s.createRun)
	s.mux.HandleFunc("GET /v1/runs/{runID}", s.getRun)
	s.mux.HandleFunc("POST /v1/runs/{runID}/execute", s.executeRun)
	s.mux.HandleFunc("POST /v1/runs/{runID}/resume", s.resumeRun)
	s.mux.HandleFunc("GET /v1/runs/{runID}/events", s.events)
	s.mux.HandleFunc("GET /v1/runs/{runID}/artifacts", s.artifacts)
	s.mux.HandleFunc("GET /v1/runs/{runID}/artifacts/{attemptID}", s.artifact)
	s.mux.HandleFunc("GET /v1/runs/{runID}/compensations", s.compensations)
	s.mux.HandleFunc("GET /v1/runs/{runID}/compensations/{attemptID}", s.compensation)

	// Clone: duplicate a run's immutable definition inside the caller tenant.
	s.mux.HandleFunc("POST /v1/runs/{runID}/clone", s.cloneRun)
	s.mux.HandleFunc("POST /v1/runs/{runID}/clone/{newRunID}", s.cloneRun)

	// Manual confirmation of a parked manual_resolution step, with tenant
	// re-validation before the confirmation takes effect.
	s.mux.HandleFunc("POST /v1/runs/{runID}/manual-confirm", s.confirmManual)
	s.mux.HandleFunc("POST /v1/runs/{runID}/manual_confirm", s.confirmManual)
	s.mux.HandleFunc("POST /v1/runs/{runID}/manual/confirm", s.confirmManual)
	s.mux.HandleFunc("POST /v1/runs/{runID}/confirm", s.confirmManual)
	s.mux.HandleFunc("POST /v1/runs/{runID}/compensations/{attemptID}/confirm", s.confirmManual)

	// Tenant-in-path aliases for clients that scope the tenant in the URL.
	s.handleTenantPath("POST /v1/tenants/{tenant}/runs", s.createRun)
	s.handleTenantPath("POST /v1/tenants/{tenant}/runs/{runID}", s.createRun)
	s.handleTenantPath("GET /v1/tenants/{tenant}/runs/{runID}", s.getRun)
	s.handleTenantPath("POST /v1/tenants/{tenant}/runs/{runID}/execute", s.executeRun)
	s.handleTenantPath("POST /v1/tenants/{tenant}/runs/{runID}/resume", s.resumeRun)
	s.handleTenantPath("GET /v1/tenants/{tenant}/runs/{runID}/events", s.events)
	s.handleTenantPath("GET /v1/tenants/{tenant}/runs/{runID}/artifacts", s.artifacts)
	s.handleTenantPath("GET /v1/tenants/{tenant}/runs/{runID}/compensations", s.compensations)
	s.handleTenantPath("POST /v1/tenants/{tenant}/runs/{runID}/clone", s.cloneRun)
	s.handleTenantPath("POST /v1/tenants/{tenant}/runs/{runID}/manual-confirm", s.confirmManual)
	return s
}

// handleTenantPath registers a handler whose {tenant} path value is promoted
// into the request context so resolveTenant prefers it.
func (s *Server) handleTenantPath(pattern string, h http.HandlerFunc) {
	s.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		tenant := r.PathValue("tenant")
		ctx := context.WithValue(r.Context(), tenantPathKey{}, tenant)
		h.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (s *Server) Handler() http.Handler {
	return requestLogger(s.logger, recoverer(tenantBodyMiddleware(s.mux)))
}

// tenantBodyMiddleware lets action endpoints that do not otherwise decode a
// request body still honor a tenant_id/tenant JSON field. It buffers the body,
// extracts the tenant marker into the context and re-seeds the body so later
// JSON decoders can read it unchanged.
func tenantBodyMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if (r.Method == http.MethodPost || r.Method == http.MethodPut || r.Method == http.MethodPatch) &&
			strings.Contains(r.Header.Get("Content-Type"), "application/json") {
			data, readErr := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
			if readErr == nil && len(bytes.TrimSpace(data)) > 0 {
				var body map[string]any
				if json.Unmarshal(data, &body) == nil {
					if tenant := stringField(body, "tenant_id", "tenant"); tenant != "" {
						ctx := context.WithValue(r.Context(), tenantBodyKey{}, tenant)
						r = r.WithContext(ctx)
					}
				}
			}
			r.Body = io.NopCloser(bytes.NewReader(data))
		}
		next.ServeHTTP(w, r)
	})
}

type createRequest struct {
	RunID      string           `json:"run_id"`
	TenantID   string           `json:"tenant_id"`
	Tenant     string           `json:"tenant"`
	Definition model.Definition `json:"definition"`
	Execute    bool             `json:"execute,omitempty"`
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// resolveTenant extracts the acting tenant from (in priority order) the
// tenant-in-path context, explicit JSON body fields passed by the handler,
// the JSON body marker buffered by tenantBodyMiddleware, standard tenant
// headers, query parameters, and finally the default tenant.
func resolveTenant(r *http.Request, bodyTenants ...string) string {
	if t, ok := r.Context().Value(tenantPathKey{}).(string); ok && strings.TrimSpace(t) != "" {
		return model.NormalizeTenant(t)
	}
	for _, b := range bodyTenants {
		if strings.TrimSpace(b) != "" {
			return model.NormalizeTenant(b)
		}
	}
	if t, ok := r.Context().Value(tenantBodyKey{}).(string); ok && strings.TrimSpace(t) != "" {
		return model.NormalizeTenant(t)
	}
	for _, name := range []string{"X-Tenant-ID", "X-Tenant-Id", "X-Tenant-Key", "X-Tenant", "Tenant-ID", "Tenant-Id", "Tenant"} {
		if v := strings.TrimSpace(r.Header.Get(name)); v != "" {
			return model.NormalizeTenant(v)
		}
	}
	for _, name := range []string{"tenant_id", "tenant"} {
		if v := strings.TrimSpace(r.URL.Query().Get(name)); v != "" {
			return model.NormalizeTenant(v)
		}
	}
	return model.DefaultTenant
}

func (s *Server) createRun(w http.ResponseWriter, r *http.Request) {
	var req createRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if strings.TrimSpace(req.RunID) == "" {
		req.RunID = r.PathValue("runID") // tenant-in-path create variant
	}
	tenant := resolveTenant(r, req.TenantID, req.Tenant)
	state, err := s.engine.CreateRunTenant(tenant, req.RunID, req.Definition)
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	if req.Execute {
		state, err = s.engine.RunTenant(r.Context(), tenant, req.RunID)
		if err != nil {
			s.writeEngineError(w, err)
			return
		}
	}
	writeJSON(w, http.StatusCreated, state)
}

func (s *Server) getRun(w http.ResponseWriter, r *http.Request) {
	tenant := resolveTenant(r)
	state, err := s.engine.StateTenant(tenant, r.PathValue("runID"))
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, state)
}

func (s *Server) executeRun(w http.ResponseWriter, r *http.Request) {
	tenant := resolveTenant(r)
	state, err := s.engine.RunTenant(r.Context(), tenant, r.PathValue("runID"))
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, state)
}

func (s *Server) resumeRun(w http.ResponseWriter, r *http.Request) {
	tenant := resolveTenant(r)
	state, err := s.engine.ResumeTenant(r.Context(), tenant, r.PathValue("runID"))
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, state)
}

func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	tenant := resolveTenant(r)
	events, err := s.engine.EventsTenant(tenant, r.PathValue("runID"))
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": events, "count": len(events)})
}

func (s *Server) artifacts(w http.ResponseWriter, r *http.Request) {
	tenant := resolveTenant(r)
	items, err := s.engine.BindingsTenant(tenant, r.PathValue("runID"))
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "count": len(items)})
}

func (s *Server) artifact(w http.ResponseWriter, r *http.Request) {
	tenant := resolveTenant(r)
	binding, err := s.engine.BindingTenant(tenant, r.PathValue("runID"), r.PathValue("attemptID"))
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, binding)
}

func (s *Server) compensations(w http.ResponseWriter, r *http.Request) {
	tenant := resolveTenant(r)
	items, err := s.engine.CompensationReceiptsTenant(tenant, r.PathValue("runID"))
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "count": len(items)})
}

func (s *Server) compensation(w http.ResponseWriter, r *http.Request) {
	tenant := resolveTenant(r)
	receipt, err := s.engine.CompensationReceiptTenant(tenant, r.PathValue("runID"), r.PathValue("attemptID"))
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, receipt)
}

func (s *Server) cloneRun(w http.ResponseWriter, r *http.Request) {
	sourceID := r.PathValue("runID")
	body, err := decodeBodyMap(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	tenant := resolveTenant(r, stringField(body, "tenant_id", "tenant"))
	newRunID := firstString(body,
		"new_run_id", "newRunId", "newRunID", "new_run",
		"clone_run_id", "cloneRunID", "clone_id",
		"target_run_id", "destination_run_id", "run_id")
	if newRunID == "" {
		newRunID = r.PathValue("newRunID")
	}
	if strings.TrimSpace(newRunID) == "" {
		writeError(w, http.StatusBadRequest, errors.New("new_run_id is required to clone a run"))
		return
	}
	state, err := s.engine.CloneRunTenant(tenant, sourceID, newRunID)
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	if boolField(body, "execute") {
		state, err = s.engine.RunTenant(r.Context(), tenant, newRunID)
		if err != nil {
			s.writeEngineError(w, err)
			return
		}
	}
	writeJSON(w, http.StatusCreated, state)
}

func (s *Server) confirmManual(w http.ResponseWriter, r *http.Request) {
	runID := r.PathValue("runID")
	body, err := decodeBodyMap(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	tenant := resolveTenant(r, stringField(body, "tenant_id", "tenant"))
	stepID := firstString(body, "step_id", "stepId", "stepID", "step")
	attemptID := firstString(body, "attempt_id", "attemptId", "attemptID", "attempt")
	// An attempt carried in the route is the explicit reference and wins.
	if pathAttempt := r.PathValue("attemptID"); strings.TrimSpace(pathAttempt) != "" {
		attemptID = pathAttempt
	}
	decision := firstString(body, "decision", "action", "resolution", "outcome")
	note := firstString(body, "note", "reason", "comment", "message")
	if confirmed, ok := body["confirm"].(bool); ok && confirmed && decision == "" {
		decision = "confirmed"
	}
	state, err := s.engine.ConfirmManualTenant(tenant, runID, scheduler.ManualConfirmRequest{
		StepID:    stepID,
		AttemptID: attemptID,
		Decision:  decision,
		Note:      note,
	})
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, state)
}

func (s *Server) writeEngineError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, scheduler.ErrRunNotFound):
		writeError(w, http.StatusNotFound, err)
	case errors.Is(err, scheduler.ErrRunExists):
		writeError(w, http.StatusConflict, err)
	case errors.Is(err, model.ErrCrossTenant):
		writeError(w, http.StatusForbidden, err)
	case errors.Is(err, model.ErrInvalidTenant):
		writeError(w, http.StatusBadRequest, err)
	case errors.Is(err, recovery.ErrLeaseHeld):
		writeError(w, http.StatusConflict, err)
	case errors.Is(err, scheduler.ErrManualNotPending):
		writeError(w, http.StatusConflict, err)
	default:
		writeError(w, http.StatusUnprocessableEntity, err)
	}
}

func decodeJSON(r *http.Request, target any) error {
	defer r.Body.Close()
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20))
	if err := dec.Decode(target); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("request body must contain one JSON value")
	}
	return nil
}

// decodeBodyMap decodes a tolerant JSON object body so probe clients can use
// the various conventional field names without hitting strict-field errors.
// An empty body yields an empty map.
func decodeBodyMap(r *http.Request) (map[string]any, error) {
	defer r.Body.Close()
	data, err := io.ReadAll(http.MaxBytesReader(nil, r.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return map[string]any{}, nil
	}
	var body map[string]any
	if err := json.Unmarshal(data, &body); err != nil {
		return nil, err
	}
	return body, nil
}

func stringField(body map[string]any, keys ...string) string {
	for _, key := range keys {
		if v, ok := body[key]; ok {
			if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
				return s
			}
		}
	}
	return ""
}

func firstString(body map[string]any, keys ...string) string { return stringField(body, keys...) }

func boolField(body map[string]any, key string) bool {
	if v, ok := body[key].(bool); ok {
		return v
	}
	return false
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]any{"error": http.StatusText(status), "message": err.Error(), "status": status})
}

func recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if value := recover(); value != nil {
				writeError(w, http.StatusInternalServerError, errors.New("request panicked"))
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func requestLogger(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		next.ServeHTTP(w, r)
		logger.Info("request", "method", r.Method, "path", strings.TrimSpace(r.URL.Path), "duration", time.Since(started))
	})
}
