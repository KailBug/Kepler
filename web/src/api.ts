import type {
    AuditEntry,
    GatewayToolInfo,
    LedgerBatchResponse,
    LedgerStatus,
    SessionEvent,
    SessionInfo,
    SideEffectEntry,
    SideEffectResult,
    SystemStatus,
    WorkerInfo,
} from './types.ts'

async function request<T>(method: string, path: string, body?: unknown): Promise<T> {
    const res = await fetch(path, {
        method,
        headers: body === undefined ? undefined : { 'Content-Type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
    })
    const text = await res.text()
    const data = text ? JSON.parse(text) : {}
    if (!res.ok) {
        throw new Error(data?.error?.message ?? `${res.status} ${res.statusText}`)
    }
    return data as T
}

export const api = {
    status: () => request<SystemStatus>('GET', '/api/v1/status'),
    listWorkers: () => request<{ workers: WorkerInfo[] }>('GET', '/api/v1/workers'),
    listTools: () => request<{ tools: GatewayToolInfo[] }>('GET', '/api/v1/tools'),
    listAudit: (params?: { sessionId?: string; toolName?: string; limit?: number }) => {
        const qs = new URLSearchParams()
        if (params?.sessionId) qs.set('sessionId', params.sessionId)
        if (params?.toolName) qs.set('toolName', params.toolName)
        if (params?.limit) qs.set('limit', String(params.limit))
        const suffix = qs.toString() ? `?${qs.toString()}` : ''
        return request<{ entries: AuditEntry[] }>('GET', `/api/v1/audit${suffix}`)
    },
    listLedger: (params?: { status?: LedgerStatus | 'all'; sessionId?: string; toolName?: string; limit?: number }) => {
        const qs = new URLSearchParams()
        if (params?.status && params.status !== 'all') qs.set('status', params.status)
        if (params?.sessionId) qs.set('sessionId', params.sessionId)
        if (params?.toolName) qs.set('toolName', params.toolName)
        if (params?.limit) qs.set('limit', String(params.limit))
        const suffix = qs.toString() ? `?${qs.toString()}` : ''
        return request<{ entries: SideEffectEntry[] }>('GET', `/api/v1/ledger${suffix}`)
    },
    approveLedger: (id: string, body: { reviewer: string; note?: string; execute?: boolean }) =>
        request<{ entry: SideEffectEntry; result?: SideEffectResult }>('POST', `/api/v1/ledger/${encodeURIComponent(id)}/approve`, body),
    executeLedger: (id: string) =>
        request<{ entry: SideEffectEntry; result?: SideEffectResult }>('POST', `/api/v1/ledger/${encodeURIComponent(id)}/execute`, {}),
    dropLedger: (id: string, body: { reviewer: string; note?: string }) =>
        request<{ entry: SideEffectEntry }>('POST', `/api/v1/ledger/${encodeURIComponent(id)}/drop`, body),
    compensateLedger: (id: string, body: { reviewer: string; note?: string }) =>
        request<{ entry: SideEffectEntry }>('POST', `/api/v1/ledger/${encodeURIComponent(id)}/compensate`, body),
    batchLedger: (body: { ids: string[]; action: 'approve' | 'approve_and_execute' | 'execute' | 'drop' | 'compensate'; reviewer: string; note?: string }) =>
        request<LedgerBatchResponse>('POST', '/api/v1/ledger/batch', body),
    listSessions: () => request<{ sessions: SessionInfo[] }>('GET', '/api/sessions'),
    createSession: (agentId: string) => request<{ session: SessionInfo }>('POST', '/api/sessions', { agentId }),
    getSession: (id: string) => request<{ session: SessionInfo; events: SessionEvent[] }>('GET', `/api/sessions/${encodeURIComponent(id)}`),
    sendMessage: (id: string, text: string) =>
        request<{ turnId: string; traceId?: string }>('POST', `/api/sessions/${encodeURIComponent(id)}/messages`, { text }),
    resolveApproval: (id: string, toolCallId: string, approved: boolean, reason?: string) =>
        request<{}>('POST', `/api/sessions/${encodeURIComponent(id)}/approvals/${encodeURIComponent(toolCallId)}`, { approved, reason }),
    resumeSession: (id: string) => request<{}>('POST', `/api/sessions/${encodeURIComponent(id)}/resume`, {}),
    cancelSession: (id: string) => request<{}>('POST', `/api/sessions/${encodeURIComponent(id)}/cancel`, {}),
    eventsUrl: (id: string) => `/api/sessions/${encodeURIComponent(id)}/events`,
}
