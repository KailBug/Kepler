package gateway

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
)

type ledgerReviewRequest struct {
	Reviewer string `json:"reviewer"`
	Note     string `json:"note"`
	Execute  bool   `json:"execute,omitempty"`
}

type ledgerBatchRequest struct {
	IDs      []string `json:"ids"`
	Action   string   `json:"action"` // "approve" | "approve_and_execute" | "execute" | "drop" | "compensate"
	Reviewer string   `json:"reviewer"`
	Note     string   `json:"note"`
}

type ledgerBatchItemResult struct {
	ID     string           `json:"id"`
	OK     bool             `json:"ok"`
	Entry  *SideEffectEntry `json:"entry,omitempty"`
	Result *CallResult      `json:"result,omitempty"`
	Error  string           `json:"error,omitempty"`
}

// MountLedgerRoutes registers the Side-Effect Ledger REST API onto mux:
//   - GET  /api/v1/ledger
//   - POST /api/v1/ledger/batch
//   - GET  /api/v1/ledger/{id}
//   - POST /api/v1/ledger/{id}/approve
//   - POST /api/v1/ledger/{id}/execute
//   - POST /api/v1/ledger/{id}/drop
//   - POST /api/v1/ledger/{id}/compensate
func (g *Gateway) MountLedgerRoutes(mux *http.ServeMux) {
	if mux == nil {
		return
	}
	mux.HandleFunc("GET /api/v1/ledger", g.handleListLedger)
	mux.HandleFunc("POST /api/v1/ledger/batch", g.handleBatchLedger)
	mux.HandleFunc("GET /api/v1/ledger/{id}", g.handleGetLedger)
	mux.HandleFunc("POST /api/v1/ledger/{id}/approve", g.handleApproveLedger)
	mux.HandleFunc("POST /api/v1/ledger/{id}/execute", g.handleExecuteLedger)
	mux.HandleFunc("POST /api/v1/ledger/{id}/drop", g.handleDropLedger)
	mux.HandleFunc("POST /api/v1/ledger/{id}/compensate", g.handleCompensateLedger)
}

func (g *Gateway) handleListLedger(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := 100
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v <= 0 {
			writeLedgerError(w, http.StatusBadRequest, "bad_request", "limit must be a positive integer")
			return
		}
		limit = v
	}
	var status LedgerStatus
	if rawStatus := strings.TrimSpace(q.Get("status")); rawStatus != "" {
		norm := NormalizeLedgerStatus(rawStatus)
		if !IsValidLedgerStatus(norm) {
			writeLedgerError(w, http.StatusBadRequest, "bad_request", "unsupported ledger status: "+rawStatus)
			return
		}
		status = norm
	}

	entries, err := g.ListSideEffects(r.Context(), LedgerFilter{
		TenantID:  firstNonEmpty(q.Get("tenantId"), q.Get("tenant")),
		AgentID:   q.Get("agentId"),
		SessionID: q.Get("sessionId"),
		ToolName:  q.Get("toolName"),
		Status:    status,
		Limit:     limit,
	})
	if err != nil {
		writeLedgerMappedError(w, err)
		return
	}
	if entries == nil {
		entries = []SideEffectEntry{}
	}
	writeLedgerJSON(w, http.StatusOK, map[string]any{"entries": entries})
}

func (g *Gateway) handleGetLedger(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	entry, err := g.GetSideEffect(r.Context(), id)
	if err != nil {
		writeLedgerMappedError(w, err)
		return
	}
	writeLedgerJSON(w, http.StatusOK, map[string]any{"entry": entry})
}

func (g *Gateway) handleApproveLedger(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	var req ledgerReviewRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeLedgerError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}

	entry, err := g.ApproveSideEffect(r.Context(), id, req.Reviewer, req.Note)
	if err != nil {
		writeLedgerMappedError(w, err)
		return
	}
	if req.Execute {
		committed, res, execErr := g.ExecuteSideEffect(r.Context(), entry.ID, 0)
		if execErr != nil {
			writeLedgerMappedError(w, execErr)
			return
		}
		writeLedgerJSON(w, http.StatusOK, map[string]any{
			"entry":  committed,
			"result": res,
		})
		return
	}
	writeLedgerJSON(w, http.StatusOK, map[string]any{"entry": entry})
}

func (g *Gateway) handleExecuteLedger(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	entry, res, err := g.ExecuteSideEffect(r.Context(), id, 0)
	if err != nil {
		writeLedgerMappedError(w, err)
		return
	}
	writeLedgerJSON(w, http.StatusOK, map[string]any{
		"entry":  entry,
		"result": res,
	})
}

func (g *Gateway) handleDropLedger(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	var req ledgerReviewRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeLedgerError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	entry, err := g.DropSideEffect(r.Context(), id, req.Reviewer, req.Note)
	if err != nil {
		writeLedgerMappedError(w, err)
		return
	}
	writeLedgerJSON(w, http.StatusOK, map[string]any{"entry": entry})
}

func (g *Gateway) handleCompensateLedger(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	var req ledgerReviewRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeLedgerError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	entry, err := g.CompensateSideEffect(r.Context(), id, req.Reviewer, req.Note)
	if err != nil {
		writeLedgerMappedError(w, err)
		return
	}
	writeLedgerJSON(w, http.StatusOK, map[string]any{"entry": entry})
}

func (g *Gateway) handleBatchLedger(w http.ResponseWriter, r *http.Request) {
	var req ledgerBatchRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeLedgerError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	action := strings.ToLower(strings.TrimSpace(req.Action))
	switch action {
	case "approve", "approve_and_execute", "execute", "drop", "compensate":
	default:
		writeLedgerError(w, http.StatusBadRequest, "bad_request", "unsupported batch action: "+req.Action)
		return
	}
	if len(req.IDs) == 0 {
		writeLedgerError(w, http.StatusBadRequest, "bad_request", "ids must be a non-empty array")
		return
	}

	results := make([]ledgerBatchItemResult, 0, len(req.IDs))
	succeeded := 0
	failed := 0
	for _, rawID := range req.IDs {
		id := strings.TrimSpace(rawID)
		if id == "" {
			continue
		}
		item := ledgerBatchItemResult{ID: id}
		switch action {
		case "approve":
			e, err := g.ApproveSideEffect(r.Context(), id, req.Reviewer, req.Note)
			if err != nil {
				item.Error = err.Error()
			} else {
				item.OK = true
				item.Entry = &e
			}
		case "approve_and_execute":
			e, err := g.ApproveSideEffect(r.Context(), id, req.Reviewer, req.Note)
			if err != nil {
				item.Error = err.Error()
			} else {
				committed, res, execErr := g.ExecuteSideEffect(r.Context(), e.ID, 0)
				if execErr != nil {
					item.Entry = &e
					item.Error = execErr.Error()
				} else {
					item.OK = true
					item.Entry = &committed
					item.Result = &res
				}
			}
		case "execute":
			committed, res, err := g.ExecuteSideEffect(r.Context(), id, 0)
			if err != nil {
				item.Error = err.Error()
			} else {
				item.OK = true
				item.Entry = &committed
				item.Result = &res
			}
		case "drop":
			e, err := g.DropSideEffect(r.Context(), id, req.Reviewer, req.Note)
			if err != nil {
				item.Error = err.Error()
			} else {
				item.OK = true
				item.Entry = &e
			}
		case "compensate":
			e, err := g.CompensateSideEffect(r.Context(), id, req.Reviewer, req.Note)
			if err != nil {
				item.Error = err.Error()
			} else {
				item.OK = true
				item.Entry = &e
			}
		}
		if item.OK {
			succeeded++
		} else {
			failed++
		}
		results = append(results, item)
	}
	writeLedgerJSON(w, http.StatusOK, map[string]any{
		"results":   results,
		"succeeded": succeeded,
		"failed":    failed,
	})
}

func decodeOptionalJSON(r *http.Request, dst any) error {
	if r.Body == nil {
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil
	}
	return json.Unmarshal(raw, dst)
}

func writeLedgerJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeLedgerError(w http.ResponseWriter, status int, code, message string) {
	writeLedgerJSON(w, status, map[string]any{
		"error": map[string]string{"code": code, "message": message},
	})
}

func writeLedgerMappedError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrLedgerNotFound):
		writeLedgerError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, ErrInvalidLedgerTransition),
		errors.Is(err, ErrIdempotencyInProgress),
		errors.Is(err, ErrIdempotencyStaleEpoch),
		errors.Is(err, ErrSideEffectDropped):
		writeLedgerError(w, http.StatusConflict, "conflict", err.Error())
	default:
		writeLedgerError(w, http.StatusInternalServerError, "internal", err.Error())
	}
}
