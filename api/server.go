package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"opgraph/model"
	"opgraph/recovery"
	"opgraph/scheduler"
	"opgraph/workflow"
)

type Server struct {
	engine *scheduler.Engine
	logger *slog.Logger
	mux    *http.ServeMux
}

func New(engine *scheduler.Engine, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	s := &Server{engine: engine, logger: logger, mux: http.NewServeMux()}
	s.mux.HandleFunc("GET /healthz", s.health)
	s.mux.HandleFunc("POST /v1/definitions", s.publishDefinition)
	s.mux.HandleFunc("GET /v1/definitions/{id}/versions", s.listDefinitions)
	s.mux.HandleFunc("GET /v1/definitions/{id}/versions/{version}", s.getDefinition)
	s.mux.HandleFunc("POST /v1/runs", s.createRun)
	s.mux.HandleFunc("GET /v1/runs/{runID}", s.getRun)
	s.mux.HandleFunc("POST /v1/runs/{runID}/execute", s.executeRun)
	s.mux.HandleFunc("POST /v1/runs/{runID}/resume", s.resumeRun)
	s.mux.HandleFunc("POST /v1/runs/{runID}/migrations", s.migrateRun)
	s.mux.HandleFunc("GET /v1/runs/{runID}/definitions", s.definitionTrace)
	s.mux.HandleFunc("GET /v1/runs/{runID}/events", s.events)
	s.mux.HandleFunc("GET /v1/runs/{runID}/artifacts", s.artifacts)
	s.mux.HandleFunc("GET /v1/runs/{runID}/compensations", s.compensations)
	return s
}

func (s *Server) Handler() http.Handler {
	return requestLogger(s.logger, recoverer(s.mux))
}

type createRequest struct {
	RunID      string           `json:"run_id"`
	Definition model.Definition `json:"definition"`
	Execute    bool             `json:"execute,omitempty"`
}

type publishRequest struct {
	Definition model.Definition `json:"definition"`
}

type migrateRequest struct {
	Definition model.Definition  `json:"definition"`
	Revision   model.RevisionMap `json:"revision_map"`
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) publishDefinition(w http.ResponseWriter, r *http.Request) {
	var req publishRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	hash, err := s.engine.PublishDefinition(req.Definition)
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"id": req.Definition.ID, "version": req.Definition.Version, "definition_hash": hash,
	})
}

func (s *Server) listDefinitions(w http.ResponseWriter, r *http.Request) {
	versions, err := s.engine.DefinitionVersions(r.PathValue("id"))
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": r.PathValue("id"), "versions": versions, "count": len(versions)})
}

func (s *Server) getDefinition(w http.ResponseWriter, r *http.Request) {
	version, err := strconv.Atoi(r.PathValue("version"))
	if err != nil || version <= 0 {
		writeError(w, http.StatusBadRequest, errors.New("version must be a positive integer"))
		return
	}
	def, err := s.engine.DefinitionRevision(r.PathValue("id"), version)
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, def)
}

func (s *Server) migrateRun(w http.ResponseWriter, r *http.Request) {
	var req migrateRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	state, err := s.engine.MigrateRun(r.PathValue("runID"), req.Definition, req.Revision)
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, state)
}

func (s *Server) definitionTrace(w http.ResponseWriter, r *http.Request) {
	defs, err := s.engine.DefinitionTrace(r.PathValue("runID"))
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": defs, "count": len(defs)})
}

func (s *Server) createRun(w http.ResponseWriter, r *http.Request) {
	var req createRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	state, err := s.engine.CreateRun(req.RunID, req.Definition)
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	if req.Execute {
		state, err = s.engine.Run(r.Context(), req.RunID)
		if err != nil {
			s.writeEngineError(w, err)
			return
		}
	}
	writeJSON(w, http.StatusCreated, state)
}

func (s *Server) getRun(w http.ResponseWriter, r *http.Request) {
	state, err := s.engine.State(r.PathValue("runID"))
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, state)
}

func (s *Server) executeRun(w http.ResponseWriter, r *http.Request) {
	state, err := s.engine.Run(r.Context(), r.PathValue("runID"))
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, state)
}

func (s *Server) resumeRun(w http.ResponseWriter, r *http.Request) {
	state, err := s.engine.Resume(r.Context(), r.PathValue("runID"))
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, state)
}

func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	events, err := s.engine.Events(r.PathValue("runID"))
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": events, "count": len(events)})
}

func (s *Server) artifacts(w http.ResponseWriter, r *http.Request) {
	items, err := s.engine.Bindings(r.PathValue("runID"))
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "count": len(items)})
}

func (s *Server) compensations(w http.ResponseWriter, r *http.Request) {
	items, err := s.engine.CompensationReceipts(r.PathValue("runID"))
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "count": len(items)})
}

func (s *Server) writeEngineError(w http.ResponseWriter, err error) {
	var incompatible *workflow.IncompatibleRevision
	switch {
	case errors.Is(err, scheduler.ErrRunNotFound):
		writeError(w, http.StatusNotFound, err)
	case errors.Is(err, scheduler.ErrRunExists), errors.Is(err, scheduler.ErrRevisionAlreadyActive), errors.Is(err, recovery.ErrDefinitionVersionExists):
		writeError(w, http.StatusConflict, err)
	case errors.As(err, &incompatible), errors.Is(err, scheduler.ErrRunTerminal):
		writeError(w, http.StatusConflict, err)
	case errors.Is(err, recovery.ErrDefinitionVersionMissing):
		writeError(w, http.StatusNotFound, err)
	default:
		writeError(w, http.StatusUnprocessableEntity, err)
	}
}

func decodeJSON(r *http.Request, target any) error {
	defer r.Body.Close()
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(target); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("request body must contain one JSON value")
	}
	return nil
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
