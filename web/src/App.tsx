import { useCallback, useEffect, useMemo, useRef, useState, type FormEvent, type KeyboardEvent } from 'react'
import { api } from './api.ts'
import { ReviewView } from './ReviewView.tsx'
import type { AuditEntry, GatewayToolInfo, SessionEvent, SessionInfo, SessionStatus, SideEffectEntry, SystemStatus, ToolCall, WorkerInfo } from './types.ts'
import { useSessionStream } from './useSessionStream.ts'

type Tab = 'review' | 'sessions' | 'workers' | 'gateway'

const STATUS_LABEL: Record<SessionStatus, string> = {
    idle: 'Idle',
    running: 'Running',
    waiting_approval: 'Waiting Approval',
}

function formatTime(ms: number) {
    if (!ms) return '-'
    return new Date(ms).toLocaleTimeString('en-US', { hour12: false })
}

function relativeSeconds(ms: number) {
    if (!ms) return '-'
    const sec = Math.max(0, Math.round((Date.now() - ms) / 1000))
    return sec < 60 ? `${sec}s ago` : `${Math.floor(sec / 60)}m ${sec % 60}s ago`
}

function formatJson(raw: string) {
    try {
        return JSON.stringify(JSON.parse(raw || '{}'), null, 2)
    } catch {
        return raw
    }
}

export function App() {
    const [tab, setTab] = useState<Tab>('sessions')
    const [system, setSystem] = useState<SystemStatus | null>(null)
    const [workers, setWorkers] = useState<WorkerInfo[]>([])
    const [sessions, setSessions] = useState<SessionInfo[]>([])
    const [tools, setTools] = useState<GatewayToolInfo[]>([])
    const [audit, setAudit] = useState<AuditEntry[]>([])
    const [ledger, setLedger] = useState<SideEffectEntry[]>([])
    const [selectedSessionId, setSelectedSessionId] = useState<string | null>(null)
    const [error, setError] = useState<string | null>(null)

    const refreshAll = useCallback(async () => {
        try {
            const [st, wk, ss, tl, au, lg] = await Promise.all([
                api.status(),
                api.listWorkers(),
                api.listSessions(),
                api.listTools(),
                api.listAudit({ limit: 50 }),
                api.listLedger({ status: 'all', limit: 200 }).catch(() => ({ entries: [] as SideEffectEntry[] })),
            ])
            setSystem(st)
            setWorkers(wk.workers ?? [])
            setSessions(ss.sessions ?? [])
            setTools(tl.tools ?? [])
            setAudit(au.entries ?? [])
            setLedger(lg.entries ?? [])
            setError(null)
        } catch (err) {
            setError(err instanceof Error ? err.message : String(err))
        }
    }, [])

    useEffect(() => {
        refreshAll()
        const timer = setInterval(refreshAll, 2500)
        return () => clearInterval(timer)
    }, [refreshAll])

    const onlineWorkers = workers.filter(w => w.status === 'online').length
    const stagedCount = ledger.filter(e => e.status === 'staged').length
    const jaegerBase = (system?.jaegerUiUrl ?? 'http://127.0.0.1:16686').replace(/\/+$/, '')

    return (
        <div className="shell">
            <header className="topbar">
                <div className="brand">
                    <strong>Kepler Control Plane</strong>
                    <span className="muted">
                        {system ? system.modules.join(' · ') : 'Connecting...'}
                    </span>
                </div>

                <nav className="tabs">
                    <button className={tab === 'review' ? 'active' : ''} onClick={() => setTab('review')}>
                        Review {stagedCount > 0 ? <span className="tab-badge">{stagedCount}</span> : `(${ledger.length})`}
                    </button>
                    <button className={tab === 'sessions' ? 'active' : ''} onClick={() => setTab('sessions')}>
                        Sessions ({sessions.length})
                    </button>
                    <button className={tab === 'workers' ? 'active' : ''} onClick={() => setTab('workers')}>
                        Workers ({onlineWorkers}/{workers.length})
                    </button>
                    <button className={tab === 'gateway' ? 'active' : ''} onClick={() => setTab('gateway')}>
                        Gateway &amp; Audit ({tools.length})
                    </button>
                </nav>

                <div className="topbar-right">
                    <a className="jaeger-link" href={jaegerBase} target="_blank" rel="noreferrer">
                        Jaeger UI ↗
                    </a>
                    <button className="ghost" onClick={refreshAll}>Refresh</button>
                </div>
            </header>

            {error && <div className="banner-error">{error}</div>}

            <div className="body">
                {tab === 'review' && (
                    <ReviewView
                        entries={ledger}
                        onRefresh={refreshAll}
                        onJumpSession={(sid) => {
                            setSelectedSessionId(sid)
                            setTab('sessions')
                        }}
                    />
                )}
                {tab === 'sessions' && (
                    <SessionsView
                        sessions={sessions}
                        selectedId={selectedSessionId}
                        onSelect={setSelectedSessionId}
                        onRefresh={refreshAll}
                        jaegerBase={jaegerBase}
                    />
                )}
                {tab === 'workers' && <WorkersView workers={workers} />}
                {tab === 'gateway' && (
                    <GatewayAuditView
                        tools={tools}
                        audit={audit}
                        onJumpSession={(sid) => {
                            setSelectedSessionId(sid)
                            setTab('sessions')
                        }}
                    />
                )}
            </div>
        </div>
    )
}

interface ToolView {
    call: ToolCall
    approval?: Extract<SessionEvent, { type: 'approval-requested' }>
    resolution?: Extract<SessionEvent, { type: 'approval-resolved' }>
    result?: Extract<SessionEvent, { type: 'tool-result' }>
}

function SessionsView({ sessions, selectedId, onSelect, onRefresh, jaegerBase }: {
    sessions: SessionInfo[]
    selectedId: string | null
    onSelect: (id: string) => void
    onRefresh: () => void
    jaegerBase: string
}) {
    const [agentId, setAgentId] = useState('kepler-default')
    const [input, setInput] = useState('')
    const [notice, setNotice] = useState<string | null>(null)
    const activeId = selectedId ?? sessions[0]?.id ?? null
    const session = sessions.find(s => s.id === activeId) ?? null
    const stream = useSessionStream(activeId)
    const bottomRef = useRef<HTMLDivElement>(null)

    useEffect(() => {
        bottomRef.current?.scrollIntoView({ block: 'end' })
    }, [stream.events.length])

    useEffect(() => {
        onRefresh()
    }, [stream.status, stream.events.length, onRefresh])

    const runAction = async (fn: () => Promise<unknown>) => {
        setNotice(null)
        try {
            await fn()
            onRefresh()
        } catch (err) {
            setNotice(err instanceof Error ? err.message : String(err))
        }
    }

    const handleCreate = () => runAction(async () => {
        const { session: created } = await api.createSession(agentId.trim() || 'kepler-default')
        onSelect(created.id)
    })

    const handleSend = (e?: FormEvent) => {
        e?.preventDefault()
        const text = input.trim()
        if (!text) return
        setInput('')
        void runAction(async () => {
            let sid = activeId
            if (!sid) {
                const { session: created } = await api.createSession(agentId.trim() || 'kepler-default')
                sid = created.id
                onSelect(sid)
            }
            await api.sendMessage(sid, text)
        })
    }

    const onKeyDown = (e: KeyboardEvent<HTMLTextAreaElement>) => {
        if (e.key === 'Enter' && !e.shiftKey && !e.nativeEvent.isComposing) handleSend(e)
    }

    const timeline = useMemo(() => {
        const items: (
            | { kind: 'user'; key: string; text: string }
            | { kind: 'assistant'; key: string; text: string }
            | { kind: 'tool'; key: string; tool: ToolView }
            | { kind: 'turn-ended'; key: string; status: string; error?: string }
        )[] = []
        const byCallId = new Map<string, ToolView>()
        for (const ev of stream.events) {
            if (ev.type === 'user') {
                items.push({ kind: 'user', key: String(ev.seq), text: ev.text })
            } else if (ev.type === 'assistant') {
                if (ev.text) items.push({ kind: 'assistant', key: String(ev.seq), text: ev.text })
                for (const call of ev.toolCalls ?? []) {
                    const tv: ToolView = { call }
                    byCallId.set(call.id, tv)
                    items.push({ kind: 'tool', key: `${ev.seq}:${call.id}`, tool: tv })
                }
            } else if (ev.type === 'approval-requested') {
                const tv = byCallId.get(ev.toolCallId)
                if (tv) tv.approval = ev
            } else if (ev.type === 'approval-resolved') {
                const tv = byCallId.get(ev.toolCallId)
                if (tv) tv.resolution = ev
            } else if (ev.type === 'tool-result') {
                const tv = byCallId.get(ev.toolCallId)
                if (tv) tv.result = ev
            } else if (ev.type === 'turn-ended' && ev.status !== 'completed') {
                items.push({ kind: 'turn-ended', key: String(ev.seq), status: ev.status, error: ev.error })
            }
        }
        return items
    }, [stream.events])

    return (
        <div className="sessions-grid">
            <aside className="pane session-list">
                <div className="new-session-box">
                    <input
                        value={agentId}
                        onChange={e => setAgentId(e.target.value)}
                        placeholder="Agent ID"
                    />
                    <button className="primary" onClick={handleCreate}>+ New</button>
                </div>
                <div className="list-scroll">
                    {sessions.length === 0 && <p className="empty-hint">No sessions yet. Click New above to create one.</p>}
                    {sessions.map(s => (
                        <button
                            key={s.id}
                            className={`session-item ${s.id === activeId ? 'active' : ''}`}
                            onClick={() => onSelect(s.id)}
                        >
                            <div className="row">
                                <span className={`dot ${s.status}`} />
                                <span className="title">{s.title || 'New Session'}</span>
                            </div>
                            <div className="meta">
                                <span>{s.agentId || 'default'}</span>
                                <span>epoch={s.leaseEpoch ?? 0} · seq={s.lastSeq}</span>
                            </div>
                        </button>
                    ))}
                </div>
            </aside>

            <section className="pane chat-pane">
                {session ? (
                    <>
                        <div className="session-meta-bar">
                            <div>
                                <strong>{session.title || 'New Session'}</strong>
                                <span className="mono small"> · {session.id.slice(0, 8)}</span>
                            </div>
                            <div className="pills">
                                <span className={`pill ${stream.status}`}>
                                    {stream.connected ? STATUS_LABEL[stream.status] : 'Reconnecting...'}
                                </span>
                                <span className="pill">worker: {session.activeWorkerId || 'idle'}</span>
                                <span className="pill">epoch: {session.leaseEpoch ?? 0}</span>
                                {session.traceId && (
                                    <a
                                        className="pill link"
                                        href={`${jaegerBase}/trace/${session.traceId}`}
                                        target="_blank"
                                        rel="noreferrer"
                                        title={session.traceId}
                                    >
                                        Trace {session.traceId.slice(0, 8)} ↗
                                    </a>
                                )}
                            </div>
                        </div>

                        <div className="messages-scroll">
                            {timeline.length === 0 && <p className="empty-hint">Send a task to dispatch to a Harness Worker.</p>}
                            {timeline.map(item => {
                                if (item.kind === 'user') return <div key={item.key} className="bubble user">{item.text}</div>
                                if (item.kind === 'assistant') return <div key={item.key} className="bubble assistant">{item.text}</div>
                                if (item.kind === 'turn-ended') {
                                    return (
                                        <div key={item.key} className={`turn-flag ${item.status}`}>
                                            Turn {item.status}{item.error ? `: ${item.error}` : ''}
                                            {item.status === 'failed' && stream.status === 'idle' && (
                                                <button onClick={() => runAction(() => api.resumeSession(session.id))}>Retry &amp; Resume</button>
                                            )}
                                        </div>
                                    )
                                }
                                const { tool } = item
                                const waiting = Boolean(tool.approval && !tool.resolution && !tool.result)
                                const stateClass = tool.result ? (tool.result.isError ? 'err' : 'ok') : waiting ? 'warn' : 'pending'
                                return (
                                    <div key={item.key} className={`tool-card ${stateClass}`}>
                                        <div className="tool-card-head">
                                            <span className="mono">⚙ {tool.call.name}</span>
                                            <span className="small">{waiting ? 'Awaiting approval' : tool.result ? (tool.result.isError ? 'Error' : 'Done') : 'Running'}</span>
                                        </div>
                                        <pre>{formatJson(tool.call.arguments)}</pre>
                                        {tool.result && <pre className="tool-out">{tool.result.content}</pre>}
                                        {waiting && (
                                            <div className="approval-bar">
                                                <span>{tool.approval?.reason ?? 'Sensitive tool requires human approval'}</span>
                                                <button
                                                    className="danger"
                                                    onClick={() => runAction(() => api.resolveApproval(session.id, tool.call.id, false, 'Rejected in Console'))}
                                                >
                                                    Reject
                                                </button>
                                                <button
                                                    className="primary"
                                                    onClick={() => runAction(() => api.resolveApproval(session.id, tool.call.id, true, 'Approved in Console'))}
                                                >
                                                    Approve &amp; Continue
                                                </button>
                                            </div>
                                        )}
                                    </div>
                                )
                            })}
                            {stream.status === 'running' && <div className="empty-hint">Worker running...</div>}
                            <div ref={bottomRef} />
                        </div>

                        {notice && <div className="inline-error">{notice}</div>}
                        <form className="composer" onSubmit={handleSend}>
                            <textarea
                                rows={2}
                                value={input}
                                onChange={e => setInput(e.target.value)}
                                onKeyDown={onKeyDown}
                                placeholder="Send a task instruction (Enter to send, Shift+Enter for newline)"
                            />
                            {stream.status === 'running' ? (
                                <button type="button" className="danger" onClick={() => runAction(() => api.cancelSession(session.id))}>
                                    Cancel
                                </button>
                            ) : (
                                <button type="submit" className="primary" disabled={!input.trim() || stream.status !== 'idle'}>
                                    Send
                                </button>
                            )}
                        </form>
                    </>
                ) : (
                    <div className="empty-state">Create or select a session to inspect its execution trace.</div>
                )}
            </section>

            <aside className="pane events-pane">
                <div className="pane-title">
                    <span>PostgreSQL Event Stream (Event Sourcing)</span>
                    <span className="mono small">{stream.events.length} events</span>
                </div>
                <div className="list-scroll">
                    {stream.events.map(ev => (
                        <details key={ev.seq} className="event-row">
                            <summary>
                                <span className="seq">#{ev.seq}</span>
                                <span className={`ev-type ${ev.type}`}>{ev.type}</span>
                                <span className="muted small">{formatTime(ev.ts)}</span>
                            </summary>
                            <pre>{JSON.stringify(ev, null, 2)}</pre>
                        </details>
                    ))}
                </div>
            </aside>
        </div>
    )
}

function WorkersView({ workers }: { workers: WorkerInfo[] }) {
    return (
        <div className="panel-wrap">
            <div className="section-head">
                <h2>Registered Harness Workers</h2>
                <span className="muted">During kill -9 failover, unreachable nodes are automatically marked stale after lease/heartbeat timeout</span>
            </div>
            <table className="data-table">
                <thead>
                    <tr>
                        <th>Status</th>
                        <th>Worker ID</th>
                        <th>Runtime</th>
                        <th>Version</th>
                        <th>Active Tasks</th>
                        <th>Capabilities</th>
                        <th>Last Heartbeat</th>
                    </tr>
                </thead>
                <tbody>
                    {workers.length === 0 && (
                        <tr><td colSpan={7} className="empty-cell">No registered Workers yet. Start a Kepler-Harness Worker (npm run start:worker).</td></tr>
                    )}
                    {workers.map(w => (
                        <tr key={w.id}>
                            <td><span className={`status-tag ${w.status}`}>{w.status}</span></td>
                            <td className="mono">{w.id}</td>
                            <td>{w.runtime}</td>
                            <td className="mono">{w.version || '-'}</td>
                            <td className="mono">{w.activeTasks}</td>
                            <td>{w.capabilities.join(', ') || '-'}</td>
                            <td>{formatTime(w.lastHeartbeatAt)} <span className="muted">({relativeSeconds(w.lastHeartbeatAt)})</span></td>
                        </tr>
                    ))}
                </tbody>
            </table>
        </div>
    )
}

function GatewayAuditView({ tools, audit, onJumpSession }: {
    tools: GatewayToolInfo[]
    audit: AuditEntry[]
    onJumpSession: (sessionId: string) => void
}) {
    const [toolFilter, setToolFilter] = useState('')
    const filteredAudit = toolFilter ? audit.filter(e => e.toolName === toolFilter) : audit

    return (
        <div className="panel-wrap">
            <div className="section-head">
                <h2>MCP Gateway Registered Tools &amp; Governance Policy</h2>
            </div>
            <table className="data-table">
                <thead>
                    <tr>
                        <th>Tool Name</th>
                        <th>Policy Effect</th>
                        <th>Policy / Approval Reason</th>
                        <th>Description</th>
                    </tr>
                </thead>
                <tbody>
                    {tools.map(t => (
                        <tr key={t.name}>
                            <td className="mono">{t.name}</td>
                            <td>
                                <span className={`status-tag ${t.policyEffect ?? 'allow'}`}>
                                    {t.policyEffect ?? (t.requireApproval ? 'require_approval' : 'allow')}
                                </span>
                            </td>
                            <td>{t.policyReason || (t.requireApproval ? 'Sensitive tool requires approval' : '-')}</td>
                            <td>{t.description}</td>
                        </tr>
                    ))}
                </tbody>
            </table>

            <div className="section-head" style={{ marginTop: 24 }}>
                <h2>Tool Execution Audit Logs (Redacted + Idempotency)</h2>
                <select value={toolFilter} onChange={e => setToolFilter(e.target.value)}>
                    <option value="">All Tools</option>
                    {tools.map(t => <option key={t.name} value={t.name}>{t.name}</option>)}
                </select>
            </div>
            <table className="data-table">
                <thead>
                    <tr>
                        <th>Time</th>
                        <th>Tool</th>
                        <th>Status</th>
                        <th>Duration</th>
                        <th>Session</th>
                        <th>Idempotency Key</th>
                        <th>Output / Error Preview (Redacted)</th>
                    </tr>
                </thead>
                <tbody>
                    {filteredAudit.length === 0 && (
                        <tr><td colSpan={7} className="empty-cell">No tool execution audit entries yet.</td></tr>
                    )}
                    {filteredAudit.map(entry => (
                        <tr key={entry.id}>
                            <td className="mono small">{formatTime(entry.createdAtMs)}</td>
                            <td className="mono">{entry.toolName}</td>
                            <td><span className={`status-tag ${entry.status}`}>{entry.status}</span></td>
                            <td className="mono">{entry.durationMs}ms</td>
                            <td>
                                {entry.sessionId ? (
                                    <button className="link-btn mono" onClick={() => onJumpSession(entry.sessionId!)}>
                                        {entry.sessionId.slice(0, 8)}
                                    </button>
                                ) : '-'}
                            </td>
                            <td className="mono small">{entry.idempotencyKey || '-'}</td>
                            <td className="preview-cell mono">{entry.error || entry.outputPreview || '-'}</td>
                        </tr>
                    ))}
                </tbody>
            </table>
        </div>
    )
}
