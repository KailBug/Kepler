package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Client talks to keplerd's REST control plane endpoints.
type Client struct {
	baseURL string
	http    *http.Client
}

func NewClient(baseURL string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	return &Client{
		baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		http:    &http.Client{Timeout: timeout},
	}
}

type StatusResponse struct {
	Service     string         `json:"service"`
	Status      string         `json:"status"`
	Modules     []string       `json:"modules"`
	JaegerUIURL string         `json:"jaegerUiUrl,omitempty"`
	SandboxPool map[string]any `json:"sandboxPool,omitempty"`
}

type WorkerInfo struct {
	ID              string   `json:"id"`
	Runtime         string   `json:"runtime"`
	Version         string   `json:"version"`
	Capabilities    []string `json:"capabilities"`
	ActiveTasks     int32    `json:"activeTasks"`
	Status          string   `json:"status"`
	LastHeartbeatAt int64    `json:"lastHeartbeatAt"`
}

type ToolInfo struct {
	Name            string `json:"name"`
	Description     string `json:"description"`
	RequireApproval bool   `json:"requireApproval"`
	PolicyEffect    string `json:"policyEffect"`
}

type SessionInfo struct {
	ID             string `json:"id"`
	AgentID        string `json:"agentId"`
	Title          string `json:"title"`
	Status         string `json:"status"`
	LastSeq        int64  `json:"lastSeq"`
	LeaseEpoch     int64  `json:"leaseEpoch"`
	ActiveWorkerID string `json:"activeWorkerId"`
	CreatedAt      int64  `json:"createdAt"`
	UpdatedAt      int64  `json:"updatedAt"`
}

type SessionDetail struct {
	Session SessionInfo      `json:"session"`
	Events  []map[string]any `json:"events"`
}

func (c *Client) Status(ctx context.Context) (StatusResponse, error) {
	var out StatusResponse
	err := c.doJSON(ctx, http.MethodGet, "/api/v1/status", nil, &out)
	return out, err
}

func (c *Client) ListWorkers(ctx context.Context) ([]WorkerInfo, error) {
	var out struct {
		Workers []WorkerInfo `json:"workers"`
	}
	err := c.doJSON(ctx, http.MethodGet, "/api/v1/workers", nil, &out)
	return out.Workers, err
}

func (c *Client) ListTools(ctx context.Context) ([]ToolInfo, error) {
	var out struct {
		Tools []ToolInfo `json:"tools"`
	}
	err := c.doJSON(ctx, http.MethodGet, "/api/v1/tools", nil, &out)
	return out.Tools, err
}

func (c *Client) ListSessions(ctx context.Context, agentID string, limit int) ([]SessionInfo, error) {
	q := url.Values{}
	if strings.TrimSpace(agentID) != "" {
		q.Set("agentId", strings.TrimSpace(agentID))
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	path := "/api/sessions"
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var out struct {
		Sessions []SessionInfo `json:"sessions"`
	}
	err := c.doJSON(ctx, http.MethodGet, path, nil, &out)
	return out.Sessions, err
}

func (c *Client) CreateSession(ctx context.Context, agentID string) (SessionInfo, error) {
	var out struct {
		Session SessionInfo `json:"session"`
	}
	err := c.doJSON(ctx, http.MethodPost, "/api/sessions", map[string]string{"agentId": agentID}, &out)
	return out.Session, err
}

func (c *Client) GetSession(ctx context.Context, id string) (SessionDetail, error) {
	var out SessionDetail
	err := c.doJSON(ctx, http.MethodGet, "/api/sessions/"+url.PathEscape(id), nil, &out)
	return out, err
}

func (c *Client) SendMessage(ctx context.Context, id, text string) (map[string]string, error) {
	var out map[string]string
	err := c.doJSON(ctx, http.MethodPost, "/api/sessions/"+url.PathEscape(id)+"/messages", map[string]string{"text": text}, &out)
	return out, err
}

func (c *Client) CancelSession(ctx context.Context, id string) error {
	return c.doJSON(ctx, http.MethodPost, "/api/sessions/"+url.PathEscape(id)+"/cancel", map[string]any{}, nil)
}

func (c *Client) ResolveApproval(ctx context.Context, sessionID, toolCallID string, approved bool, reason string) error {
	path := "/api/sessions/" + url.PathEscape(sessionID) + "/approvals/" + url.PathEscape(toolCallID)
	return c.doJSON(ctx, http.MethodPost, path, map[string]any{
		"approved": approved,
		"reason":   reason,
	}, nil)
}

func (c *Client) doJSON(ctx context.Context, method, path string, body any, dst any) error {
	var reqBody io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reqBody = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reqBody)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("%s %s failed (HTTP %d): %s", method, path, resp.StatusCode, strings.TrimSpace(string(rawResp)))
	}
	if dst != nil && len(bytes.TrimSpace(rawResp)) > 0 {
		if err := json.Unmarshal(rawResp, dst); err != nil {
			return fmt.Errorf("decode %s %s response: %w", method, path, err)
		}
	}
	return nil
}
