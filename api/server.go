package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"opgraph/model"
	"opgraph/scheduler"
	"opgraph/tickets"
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
	s.mux.HandleFunc("POST /v1/runs", s.createRun)
	s.mux.HandleFunc("GET /v1/runs/{runID}", s.getRun)
	s.mux.HandleFunc("POST /v1/runs/{runID}/execute", s.executeRun)
	s.mux.HandleFunc("POST /v1/runs/{runID}/resume", s.resumeRun)
	s.mux.HandleFunc("GET /v1/runs/{runID}/events", s.events)
	s.mux.HandleFunc("GET /v1/runs/{runID}/artifacts", s.artifacts)
	s.mux.HandleFunc("GET /v1/runs/{runID}/compensations", s.compensations)
	s.mux.HandleFunc("GET /v1/runs/{runID}/tickets", s.tickets)
	s.mux.HandleFunc("POST /v1/runs/{runID}/tickets/{ticketID}/confirm", s.confirmTicket)
	s.mux.HandleFunc("POST /v1/runs/{runID}/tickets/{ticketID}/reject", s.rejectTicket)
	s.mux.HandleFunc("POST /v1/runs/{runID}/tickets/{ticketID}/reissue", s.reissueTicket)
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

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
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

func (s *Server) tickets(w http.ResponseWriter, r *http.Request) {
	items, err := s.engine.Tickets(r.PathValue("runID"))
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "count": len(items)})
}

type confirmTicketRequest struct {
	Version     int    `json:"version"`
	ConfirmedBy string `json:"confirmed_by"`
	Note        string `json:"note,omitempty"`
}

func (s *Server) confirmTicket(w http.ResponseWriter, r *http.Request) {
	var req confirmTicketRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if req.Version <= 0 || req.ConfirmedBy == "" {
		writeError(w, http.StatusBadRequest, errors.New("version and confirmed_by are required"))
		return
	}
	state, err := s.engine.ConfirmTicket(r.PathValue("runID"), r.PathValue("ticketID"), req.Version, req.ConfirmedBy, req.Note)
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, state)
}

type rejectTicketRequest struct {
	Version    int    `json:"version"`
	RejectedBy string `json:"rejected_by"`
	Reason     string `json:"reason"`
}

func (s *Server) rejectTicket(w http.ResponseWriter, r *http.Request) {
	var req rejectTicketRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if req.Version <= 0 || req.RejectedBy == "" || req.Reason == "" {
		writeError(w, http.StatusBadRequest, errors.New("version, rejected_by and reason are required"))
		return
	}
	state, err := s.engine.RejectTicket(r.PathValue("runID"), r.PathValue("ticketID"), req.Version, req.RejectedBy, req.Reason)
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, state)
}

type reissueTicketRequest struct {
	SuggestedAction       string `json:"suggested_action,omitempty"`
	ConfirmationCondition string `json:"confirmation_condition,omitempty"`
	TTLSeconds            int64  `json:"ttl_seconds,omitempty"`
}

func (s *Server) reissueTicket(w http.ResponseWriter, r *http.Request) {
	var req reissueTicketRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if req.SuggestedAction == "" && req.ConfirmationCondition == "" && req.TTLSeconds <= 0 {
		writeError(w, http.StatusBadRequest, errors.New("reissue requires a new suggested action, confirmation condition or ttl"))
		return
	}
	ticket, err := s.engine.ReissueTicket(r.PathValue("runID"), r.PathValue("ticketID"), req.SuggestedAction, req.ConfirmationCondition, time.Duration(req.TTLSeconds)*time.Second)
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ticket)
}

func (s *Server) writeEngineError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, scheduler.ErrRunNotFound):
		writeError(w, http.StatusNotFound, err)
	case errors.Is(err, scheduler.ErrRunExists):
		writeError(w, http.StatusConflict, err)
	case errors.Is(err, tickets.ErrTicketNotFound):
		writeError(w, http.StatusNotFound, err)
	case errors.Is(err, tickets.ErrTicketVersion), errors.Is(err, tickets.ErrTicketClosed), errors.Is(err, tickets.ErrTicketExpired):
		writeError(w, http.StatusConflict, err)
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
