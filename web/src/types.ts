// Kepler Console frontend protocol types: aligned with the Harness @kepler/protocol event model,
// extended with Kepler runtime fields (agentId / activeWorkerId / leaseEpoch / traceId / workers / tools / audit).

export type SessionStatus = 'idle' | 'running' | 'waiting_approval'
export type TurnStatus = 'completed' | 'max-steps' | 'suspended' | 'failed' | 'cancelled'

export interface ToolCall {
    id: string
    name: string
    arguments: string
}

export type SessionEventPayload =
    | { type: 'user'; text: string }
    | { type: 'assistant'; text: string; toolCalls?: ToolCall[] }
    | { type: 'tool-result'; toolCallId: string; name: string; content: string; isError?: boolean }
    | { type: 'approval-requested'; toolCallId: string; name: string; arguments: string; reason?: string }
    | { type: 'approval-resolved'; toolCallId: string; approved: boolean; reason?: string }
    | { type: 'turn-ended'; status: TurnStatus; error?: string }

export type SessionEvent = SessionEventPayload & {
    id: string
    seq: number
    sessionId: string
    turnId: string
    ts: number
}

export interface SessionInfo {
    id: string
    agentId?: string
    title: string
    status: SessionStatus
    createdAt: number
    updatedAt: number
    lastSeq: number
    activeWorkerId?: string
    leaseEpoch?: number
    traceId?: string
}

export interface WorkerInfo {
    id: string
    runtime: string
    version: string
    capabilities: string[]
    activeTasks: number
    status: 'online' | 'stale'
    lastHeartbeatAt: number
    createdAt: number
}

export interface GatewayToolInfo {
    name: string
    description: string
    inputSchema: Record<string, unknown>
    requireApproval?: boolean
    policyEffect?: 'allow' | 'stage' | 'require_approval' | 'deny'
    policyReason?: string
}

export interface AuditEntry {
    id: string
    tenantId?: string
    agentId?: string
    sessionId?: string
    turnId?: string
    toolCallId?: string
    idempotencyKey?: string
    toolName: string
    arguments: unknown
    status: 'ok' | 'error' | 'cached' | 'denied' | 'staged' | 'dropped' | 'compensated'
    outputPreview?: string
    error?: string
    durationMs: number
    createdAtMs: number
}

export type LedgerStatus = 'staged' | 'approved' | 'executing' | 'committed' | 'dropped' | 'compensated'

export interface SideEffectResult {
    content: string
    isError?: boolean
}

export interface SideEffectEntry {
    id: string
    idempotencyKey: string
    tenantId?: string
    agentId?: string
    sessionId?: string
    turnId?: string
    toolCallId?: string
    toolName: string
    arguments: unknown
    classification?: string
    riskLevel?: 'low' | 'medium' | 'high' | string
    target?: string
    httpMethod?: string
    status: LedgerStatus
    reason?: string
    reviewer?: string
    reviewNote?: string
    compensationNote?: string
    result?: SideEffectResult
    leaseEpoch?: number
    leaseExpiresAtMs?: number
    createdAtMs: number
    updatedAtMs: number
    stagedAtMs?: number
    approvedAtMs?: number
    committedAtMs?: number
    droppedAtMs?: number
    compensatedAtMs?: number
}

export interface LedgerBatchItemResult {
    id: string
    ok: boolean
    entry?: SideEffectEntry
    result?: SideEffectResult
    error?: string
}

export interface LedgerBatchResponse {
    results: LedgerBatchItemResult[]
    succeeded: number
    failed: number
}

export interface SystemStatus {
    service: string
    status: string
    modules: string[]
    jaegerUiUrl?: string
}
