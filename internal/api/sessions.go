package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/KailBug/Kepler/internal/runtime"
	"github.com/KailBug/Kepler/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

// SessionRoutesOptions wires user-facing REST + SSE routes to the Runtime Store & Notifier.
type SessionRoutesOptions struct {
	Store            runtime.Store
	Notifier         runtime.Notifier
	OnTaskCreated    func()
	Heartbeat        time.Duration
	WorkerStaleAfter time.Duration
}

// MountSessionRoutes registers user-facing HTTP + SSE endpoints aligned with @kepler/protocol:
//   - GET  /api/v1/workers
//   - GET  /api/sessions
//   - POST /api/sessions
//   - GET  /api/sessions/{id}
//   - GET  /api/sessions/{id}/events?since=seq (SSE + Last-Event-ID replay)
//   - POST /api/sessions/{id}/messages
//   - POST /api/sessions/{id}/approvals/{toolCallId}
//   - POST /api/sessions/{id}/resume
//   - POST /api/sessions/{id}/cancel
//   - POST /api/tasks/{id}/cancel
func MountSessionRoutes(mux *http.ServeMux, opts SessionRoutesOptions) {
	notifier := opts.Notifier
	if notifier == nil {
		notifier = runtime.NewLocalNotifier()
	}
	heartbeat := opts.Heartbeat
	if heartbeat <= 0 {
		heartbeat = 15 * time.Second
	}
	staleAfter := opts.WorkerStaleAfter
	if staleAfter <= 0 {
		staleAfter = 30 * time.Second
	}
	notifyTask := func() {
		if opts.OnTaskCreated != nil {
			opts.OnTaskCreated()
		}
	}

	mux.HandleFunc("GET /api/v1/workers", func(w http.ResponseWriter, r *http.Request) {
		workers, err := opts.Store.ListWorkers(r.Context())
		if err != nil {
			writeStoreError(w, err)
			return
		}
		nowMs := time.Now().UnixMilli()
		staleMs := staleAfter.Milliseconds()
		out := make([]wireWorkerInfo, len(workers))
		for i, wk := range workers {
			status := "online"
			if nowMs-wk.LastHeartbeatMs > staleMs {
				status = "stale"
			}
			caps := wk.Capabilities
			if caps == nil {
				caps = []string{}
			}
			out[i] = wireWorkerInfo{
				ID:              wk.ID,
				Runtime:         wk.Runtime,
				Version:         wk.Version,
				Capabilities:    caps,
				ActiveTasks:     wk.ActiveTasks,
				Status:          status,
				LastHeartbeatAt: wk.LastHeartbeatMs,
				CreatedAt:       wk.CreatedAtMs,
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{"workers": out})
	})

	mux.HandleFunc("GET /api/sessions", func(w http.ResponseWriter, r *http.Request) {
		agentID := r.URL.Query().Get("agentId")
		limit := 0
		if raw := r.URL.Query().Get("limit"); raw != "" {
			v, err := strconv.Atoi(raw)
			if err != nil || v < 0 {
				writeError(w, http.StatusBadRequest, "bad_request", "limit must be a non-negative integer")
				return
			}
			limit = v
		}
		sessions, err := opts.Store.ListSessions(r.Context(), agentID, limit)
		if err != nil {
			writeStoreError(w, err)
			return
		}
		out := make([]wireSessionInfo, len(sessions))
		for i, s := range sessions {
			out[i] = toWireSession(s)
		}
		writeJSON(w, http.StatusOK, map[string]any{"sessions": out})
	})

	mux.HandleFunc("POST /api/sessions", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			AgentID string `json:"agentId"`
		}
		if err := readOptionalJSON(r, &req); err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", err.Error())
			return
		}
		sess, err := opts.Store.CreateSession(r.Context(), req.AgentID)
		if err != nil {
			writeStoreError(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, map[string]any{"session": toWireSession(sess)})
	})

	mux.HandleFunc("GET /api/sessions/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		sess, evs, err := opts.Store.GetSession(r.Context(), id)
		if err != nil {
			writeStoreError(w, err)
			return
		}
		wireEvents := make([]map[string]any, len(evs))
		for i, ev := range evs {
			wireEvents[i] = toWireEvent(ev)
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"session": toWireSession(sess),
			"events":  wireEvents,
		})
	})

	mux.HandleFunc("POST /api/sessions/{id}/messages", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		var req struct {
			Text string `json:"text"`
		}
		if err := readOptionalJSON(r, &req); err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", err.Error())
			return
		}
		if strings.TrimSpace(req.Text) == "" {
			writeError(w, http.StatusBadRequest, "bad_request", "text must be a non-empty string")
			return
		}
		ctx := telemetry.ExtractHTTPHeaders(r.Context(), r.Header)
		ctx, span := telemetry.Tracer("kepler.api").Start(ctx, "kepler.session.send_message")
		defer span.End()
		span.SetAttributes(attribute.String("kepler.session_id", id))

		turnID, _, task, err := opts.Store.SubmitUserMessage(ctx, id, req.Text)
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			writeStoreError(w, err)
			return
		}
		span.SetAttributes(attribute.String("kepler.turn_id", turnID))
		notifier.Notify(id)
		notifyTask()
		resp := map[string]string{"turnId": turnID}
		if tid := telemetry.TraceIDFromTraceparent(task.Traceparent); tid != "" {
			resp["traceId"] = tid
		}
		writeJSON(w, http.StatusAccepted, resp)
	})

	mux.HandleFunc("POST /api/sessions/{id}/approvals/{toolCallId}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		toolCallID := r.PathValue("toolCallId")
		var req struct {
			Approved *bool  `json:"approved"`
			Reason   string `json:"reason"`
		}
		if err := readOptionalJSON(r, &req); err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", err.Error())
			return
		}
		if req.Approved == nil {
			writeError(w, http.StatusBadRequest, "bad_request", "approved must be a boolean")
			return
		}
		ctx := telemetry.ExtractHTTPHeaders(r.Context(), r.Header)
		ctx, span := telemetry.Tracer("kepler.api").Start(ctx, "kepler.session.resolve_approval")
		defer span.End()
		span.SetAttributes(
			attribute.String("kepler.session_id", id),
			attribute.String("kepler.tool_call_id", toolCallID),
			attribute.Bool("kepler.approval.approved", *req.Approved),
		)

		if _, _, err := opts.Store.ResolveApproval(ctx, id, toolCallID, *req.Approved, req.Reason); err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			writeStoreError(w, err)
			return
		}
		notifier.Notify(id)
		notifyTask()
		writeJSON(w, http.StatusAccepted, map[string]any{})
	})

	mux.HandleFunc("POST /api/sessions/{id}/resume", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if _, err := opts.Store.ResumeSession(r.Context(), id); err != nil {
			writeStoreError(w, err)
			return
		}
		notifier.Notify(id)
		notifyTask()
		writeJSON(w, http.StatusAccepted, map[string]any{})
	})

	mux.HandleFunc("POST /api/sessions/{id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if err := opts.Store.CancelSession(r.Context(), id); err != nil {
			writeStoreError(w, err)
			return
		}
		notifier.Notify(id)
		writeJSON(w, http.StatusAccepted, map[string]any{})
	})

	mux.HandleFunc("POST /api/tasks/{id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if err := opts.Store.CancelTask(r.Context(), id); err != nil {
			writeStoreError(w, err)
			return
		}
		if task, err := opts.Store.GetTask(r.Context(), id); err == nil && task.SessionID != "" {
			notifier.Notify(task.SessionID)
		}
		writeJSON(w, http.StatusAccepted, map[string]any{})
	})

	mux.HandleFunc("GET /api/sessions/{id}/events", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		rawSince := r.URL.Query().Get("since")
		if rawSince == "" {
			rawSince = r.Header.Get("Last-Event-ID")
		}
		var since int64
		if rawSince != "" {
			v, err := strconv.ParseInt(rawSince, 10, 64)
			if err != nil || v < 0 {
				writeError(w, http.StatusBadRequest, "bad_request", "since must be a non-negative integer")
				return
			}
			since = v
		}

		// Subscribe BEFORE initial query so no event is missed between replay and live stream.
		notifyCh, unsub := notifier.Subscribe(id)
		defer unsub()

		sess, _, err := opts.Store.GetSession(r.Context(), id)
		if err != nil {
			writeStoreError(w, err)
			return
		}

		flusher, ok := w.(http.Flusher)
		if !ok {
			writeError(w, http.StatusInternalServerError, "internal", "streaming unsupported")
			return
		}

		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache, no-transform")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprint(w, "retry: 2000\n\n")
		flusher.Flush()

		lastSeq := since
		lastStatus := ""
		writeFrame := func(event string, data any, idSeq *int64) error {
			raw, err := json.Marshal(data)
			if err != nil {
				return err
			}
			if idSeq != nil {
				if _, err := fmt.Fprintf(w, "id: %d\n", *idSeq); err != nil {
					return err
				}
			}
			if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, raw); err != nil {
				return err
			}
			flusher.Flush()
			return nil
		}

		flush := func(current *runtime.Session) error {
			if current == nil {
				s, _, err := opts.Store.GetSession(r.Context(), id)
				if err != nil {
					return err
				}
				current = &s
			}
			evs, err := opts.Store.ListEvents(r.Context(), id, lastSeq)
			if err != nil {
				return err
			}
			for _, ev := range evs {
				seq := ev.Seq
				if err := writeFrame("event", toWireEvent(ev), &seq); err != nil {
					return err
				}
				lastSeq = seq
			}
			if current.Status != lastStatus {
				lastStatus = current.Status
				if err := writeFrame("status", map[string]string{"status": current.Status}, nil); err != nil {
					return err
				}
			}
			return nil
		}

		if err := flush(&sess); err != nil {
			return
		}
		ticker := time.NewTicker(heartbeat)
		defer ticker.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-notifyCh:
				if err := flush(nil); err != nil {
					return
				}
			case <-ticker.C:
				if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil {
					return
				}
				flusher.Flush()
			}
		}
	})
}

type wireWorkerInfo struct {
	ID              string   `json:"id"`
	Runtime         string   `json:"runtime"`
	Version         string   `json:"version"`
	Capabilities    []string `json:"capabilities"`
	ActiveTasks     int32    `json:"activeTasks"`
	Status          string   `json:"status"`
	LastHeartbeatAt int64    `json:"lastHeartbeatAt"`
	CreatedAt       int64    `json:"createdAt"`
}

// wireSessionInfo matches @kepler/protocol SessionInfo plus Kepler runtime fields.
type wireSessionInfo struct {
	ID             string `json:"id"`
	AgentID        string `json:"agentId,omitempty"`
	Title          string `json:"title"`
	Status         string `json:"status"`
	CreatedAt      int64  `json:"createdAt"`
	UpdatedAt      int64  `json:"updatedAt"`
	LastSeq        int64  `json:"lastSeq"`
	ActiveWorkerID string `json:"activeWorkerId,omitempty"`
	LeaseEpoch     int64  `json:"leaseEpoch,omitempty"`
	TraceID        string `json:"traceId,omitempty"`
}

func toWireSession(s runtime.Session) wireSessionInfo {
	return wireSessionInfo{
		ID:             s.ID,
		AgentID:        s.AgentID,
		Title:          s.Title,
		Status:         s.Status,
		CreatedAt:      s.CreatedAtMs,
		UpdatedAt:      s.UpdatedAtMs,
		LastSeq:        s.LastSeq,
		ActiveWorkerID: s.ActiveWorkerID,
		LeaseEpoch:     s.LeaseEpoch,
		TraceID:        s.LastTraceID,
	}
}

// toWireEvent flattens payload fields into the top-level event object to match @kepler/protocol SessionEvent.
func toWireEvent(ev runtime.Event) map[string]any {
	out := make(map[string]any, 8)
	if len(ev.Payload) > 0 {
		_ = json.Unmarshal(ev.Payload, &out)
	}
	out["id"] = ev.ID
	out["seq"] = ev.Seq
	out["sessionId"] = ev.SessionID
	out["turnId"] = ev.TurnID
	out["type"] = ev.Type
	out["ts"] = ev.TsMs
	return out
}

func readOptionalJSON(r *http.Request, dst any) error {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return err
	}
	trimmed := strings.TrimSpace(string(body))
	if trimmed == "" {
		return nil
	}
	return json.Unmarshal([]byte(trimmed), dst)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]string{
			"code":    code,
			"message": message,
		},
	})
}

func writeStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, runtime.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, runtime.ErrSessionBusy),
		errors.Is(err, runtime.ErrNotWaitingReview),
		errors.Is(err, runtime.ErrStaleEpoch),
		errors.Is(err, runtime.ErrTaskCancelled),
		errors.Is(err, runtime.ErrTaskDeadLettered),
		errors.Is(err, runtime.ErrTaskTerminal):
		writeError(w, http.StatusConflict, "conflict", err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "internal", err.Error())
	}
}
