// Kepler User-Plane Protocol v0.
//
// Shared semantics between the local Harness webserver and Kepler (keplerd) user-plane APIs:
// identical resources (Session / Event), commands (submit message / approve / cancel), and event stream (SSE + seq resumption).
// Future versions will follow the protobuf definitions under proto/kepler/v1 in the Kepler repository, with 1:1 matching field names.
// This package contains types only and zero runtime code, so both frontend and server can use `import type`.

export const PROTOCOL_VERSION = 'v0'

// ---------- Resources ----------

export type SessionStatus = 'idle' | 'running' | 'waiting_approval'

export interface SessionInfo {
    id: string
    // Derived from the first user message; empty string when there are no messages
    title: string
    status: SessionStatus
    createdAt: number
    updatedAt: number
    // Sequence number of the last persisted event; 0 when there are no events
    lastSeq: number
}

export interface ToolCall {
    id: string
    name: string
    // JSON string
    arguments: string
}

// Terminal status of a Turn:
// - completed: the model produced a final answer
// - max-steps: stopped after reaching the maximum step limit
// - suspended: waiting for human approval (resumable)
// - failed: execution error (resumable / retryable)
// - cancelled: cancelled by the user or superseded by new input
export type TurnStatus = 'completed' | 'max-steps' | 'suspended' | 'failed' | 'cancelled'

// Persisted event payload. A session = an append-only log of these events.
export type SessionEventPayload =
    | { type: 'user'; text: string }
    | { type: 'assistant'; text: string; toolCalls?: ToolCall[] }
    | { type: 'tool-result'; toolCallId: string; name: string; content: string; isError?: boolean }
    | { type: 'approval-requested'; toolCallId: string; name: string; arguments: string; reason?: string }
    | { type: 'approval-resolved'; toolCallId: string; approved: boolean; reason?: string }
    | { type: 'turn-ended'; status: TurnStatus; error?: string }

export type SessionEventType = SessionEventPayload['type']

// Event envelope: every persisted event carries a globally unique id, per-session monotonically increasing seq, and its turnId.
export type SessionEvent = SessionEventPayload & {
    id: string
    seq: number
    sessionId: string
    turnId: string
    ts: number
}

// ---------- Event Stream (GET /api/sessions/:id/events, SSE) ----------
//
// The SSE `event` field uses the keys below, and the `data` field holds the JSON of the corresponding value.
// Only `event` frames carry an SSE id (= seq); on reconnect the browser automatically sends Last-Event-ID
// so the server can replay events with higher seq. `delta` / `status` are ephemeral frames and are not replayed.
export interface StreamFrames {
    // A persisted event
    event: SessionEvent
    // Streaming text delta from the model; the subsequent assistant event is authoritative for final text
    delta: { turnId: string; text: string }
    // Session status change; error reports failures that cannot be written to the event log
    status: { status: SessionStatus; error?: string }
}

export type StreamFrameName = keyof StreamFrames

// ---------- Commands ----------

// POST /api/sessions -> 201
export interface CreateSessionResponse {
    session: SessionInfo
}

// GET /api/sessions -> 200 (sorted by updatedAt descending)
export interface ListSessionsResponse {
    sessions: SessionInfo[]
}

// GET /api/sessions/:id -> 200
export interface GetSessionResponse {
    session: SessionInfo
    events: SessionEvent[]
}

// POST /api/sessions/:id/messages -> 202 (returns immediately without waiting for turn completion)
export interface SendMessageRequest {
    text: string
}

export interface SendMessageResponse {
    turnId: string
}

// POST /api/sessions/:id/approvals/:toolCallId -> 202
export interface ResolveApprovalRequest {
    approved: boolean
    reason?: string
}

// POST /api/sessions/:id/cancel -> 202

// Response body for all 4xx / 5xx errors
export type ErrorCode = 'bad_request' | 'not_found' | 'conflict' | 'internal'

export interface ErrorResponse {
    error: { code: ErrorCode; message: string }
}
