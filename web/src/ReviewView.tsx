import { useMemo, useState } from 'react'
import { api } from './api.ts'
import type { LedgerStatus, SideEffectEntry } from './types.ts'

type FilterStatus = LedgerStatus | 'all'

const STATUS_FILTERS: { value: FilterStatus; label: string }[] = [
    { value: 'staged', label: 'Staged' },
    { value: 'approved', label: 'Approved' },
    { value: 'committed', label: 'Committed' },
    { value: 'dropped', label: 'Dropped' },
    { value: 'compensated', label: 'Compensated' },
    { value: 'all', label: 'All' },
]

function formatTime(ms?: number) {
    if (!ms) return '-'
    return new Date(ms).toLocaleTimeString('en-US', { hour12: false })
}

function prettyArgs(args: unknown) {
    if (typeof args === 'string') {
        try {
            return JSON.stringify(JSON.parse(args), null, 2)
        } catch {
            return args
        }
    }
    try {
        return JSON.stringify(args ?? {}, null, 2)
    } catch {
        return String(args)
    }
}

function entryKey(e: SideEffectEntry) {
    return e.id || e.idempotencyKey
}

export function ReviewView({
    entries,
    onRefresh,
    onJumpSession,
}: {
    entries: SideEffectEntry[]
    onRefresh: () => void
    onJumpSession: (sessionId: string) => void
}) {
    const [statusFilter, setStatusFilter] = useState<FilterStatus>('staged')
    const [query, setQuery] = useState('')
    const [reviewer, setReviewer] = useState('console-reviewer')
    const [note, setNote] = useState('')
    const [selectedIds, setSelectedIds] = useState<Set<string>>(new Set())
    const [activeId, setActiveId] = useState<string | null>(null)
    const [busy, setBusy] = useState(false)
    const [feedback, setFeedback] = useState<{ kind: 'ok' | 'err'; text: string } | null>(null)

    const counts = useMemo(() => {
        const map: Record<string, number> = { all: entries.length }
        for (const e of entries) {
            map[e.status] = (map[e.status] ?? 0) + 1
        }
        return map
    }, [entries])

    const filtered = useMemo(() => {
        const q = query.trim().toLowerCase()
        return entries.filter(e => {
            if (statusFilter !== 'all' && e.status !== statusFilter) return false
            if (!q) return true
            return (
                e.toolName.toLowerCase().includes(q) ||
                (e.target ?? '').toLowerCase().includes(q) ||
                (e.httpMethod ?? '').toLowerCase().includes(q) ||
                (e.sessionId ?? '').toLowerCase().includes(q) ||
                (e.agentId ?? '').toLowerCase().includes(q) ||
                e.idempotencyKey.toLowerCase().includes(q)
            )
        })
    }, [entries, statusFilter, query])

    const activeEntry = useMemo(() => {
        if (activeId) {
            const match = filtered.find(e => entryKey(e) === activeId)
            if (match) return match
        }
        return filtered[0] ?? null
    }, [filtered, activeId])

    const visibleSelected = useMemo(
        () => filtered.filter(e => selectedIds.has(entryKey(e))),
        [filtered, selectedIds],
    )
    const selectedStagedIds = useMemo(
        () => visibleSelected.filter(e => e.status === 'staged').map(entryKey),
        [visibleSelected],
    )
    const selectedApprovedIds = useMemo(
        () => visibleSelected.filter(e => e.status === 'approved').map(entryKey),
        [visibleSelected],
    )
    const selectedDroppableIds = useMemo(
        () => visibleSelected.filter(e => e.status === 'staged' || e.status === 'approved').map(entryKey),
        [visibleSelected],
    )

    const allVisibleSelected = filtered.length > 0 && visibleSelected.length === filtered.length

    const toggleSelectAll = () => {
        if (allVisibleSelected) {
            setSelectedIds(new Set())
        } else {
            setSelectedIds(new Set(filtered.map(entryKey)))
        }
    }

    const toggleOne = (id: string) => {
        setSelectedIds(prev => {
            const next = new Set(prev)
            if (next.has(id)) next.delete(id)
            else next.add(id)
            return next
        })
    }

    const runAction = async (label: string, fn: () => Promise<string>) => {
        setBusy(true)
        setFeedback(null)
        try {
            const msg = await fn()
            setFeedback({ kind: 'ok', text: msg })
            setSelectedIds(new Set())
            onRefresh()
        } catch (err) {
            setFeedback({
                kind: 'err',
                text: `${label} failed: ${err instanceof Error ? err.message : String(err)}`,
            })
        } finally {
            setBusy(false)
        }
    }

    const handleBatch = (action: 'approve' | 'approve_and_execute' | 'execute' | 'drop', ids: string[]) => {
        if (ids.length === 0) return
        void runAction(action, async () => {
            const res = await api.batchLedger({
                ids,
                action,
                reviewer: reviewer.trim() || 'console-reviewer',
                note: note.trim() || `Batch ${action} from Kepler Console`,
            })
            if (res.failed > 0) {
                const firstErr = res.results.find(r => !r.ok)?.error ?? 'partial failure'
                throw new Error(`${res.succeeded} succeeded, ${res.failed} failed (${firstErr})`)
            }
            return `Batch ${action}: ${res.succeeded} side effect(s) updated.`
        })
    }

    const handleSingleApprove = (entry: SideEffectEntry, execute: boolean) => {
        const id = entryKey(entry)
        void runAction(execute ? 'Approve & Commit' : 'Approve', async () => {
            const res = await api.approveLedger(id, {
                reviewer: reviewer.trim() || 'console-reviewer',
                note: note.trim() || 'Approved in Kepler Console',
                execute,
            })
            return execute
                ? `Committed ${res.entry.toolName} (${res.entry.status}).`
                : `Approved ${res.entry.toolName} (ready for execution).`
        })
    }

    const handleSingleExecute = (entry: SideEffectEntry) => {
        const id = entryKey(entry)
        void runAction('Execute', async () => {
            const res = await api.executeLedger(id)
            return `Executed ${res.entry.toolName} (${res.entry.status}).`
        })
    }

    const handleSingleDrop = (entry: SideEffectEntry) => {
        const id = entryKey(entry)
        void runAction('Drop', async () => {
            const res = await api.dropLedger(id, {
                reviewer: reviewer.trim() || 'console-reviewer',
                note: note.trim() || 'Dropped in Kepler Console',
            })
            return `Dropped ${res.entry.toolName}.`
        })
    }

    const handleSingleCompensate = (entry: SideEffectEntry) => {
        const id = entryKey(entry)
        void runAction('Compensate', async () => {
            const res = await api.compensateLedger(id, {
                reviewer: reviewer.trim() || 'console-reviewer',
                note: note.trim() || 'Marked compensated in Kepler Console',
            })
            return `Marked ${res.entry.toolName} as compensated.`
        })
    }

    return (
        <div className="review-shell">
            <div className="review-toolbar">
                <div className="review-toolbar-row">
                    <div className="status-filter-bar">
                        {STATUS_FILTERS.map(f => (
                            <button
                                key={f.value}
                                className={`filter-pill ${statusFilter === f.value ? 'active' : ''}`}
                                onClick={() => {
                                    setStatusFilter(f.value)
                                    setSelectedIds(new Set())
                                }}
                            >
                                {f.label} ({counts[f.value] ?? 0})
                            </button>
                        ))}
                    </div>
                    <input
                        className="review-input search"
                        value={query}
                        onChange={e => setQuery(e.target.value)}
                        placeholder="Filter by tool, target, method, session..."
                    />
                </div>

                <div className="review-toolbar-row batch-bar">
                    <div className="reviewer-inputs">
                        <label className="small muted">Reviewer</label>
                        <input
                            className="review-input"
                            value={reviewer}
                            onChange={e => setReviewer(e.target.value)}
                            placeholder="Reviewer name"
                        />
                        <input
                            className="review-input note"
                            value={note}
                            onChange={e => setNote(e.target.value)}
                            placeholder="Optional review / compensation note..."
                        />
                    </div>

                    <div className="batch-actions">
                        <label className="select-all-toggle small">
                            <input
                                type="checkbox"
                                checked={allVisibleSelected}
                                onChange={toggleSelectAll}
                                disabled={filtered.length === 0}
                            />
                            Select all ({visibleSelected.length}/{filtered.length})
                        </label>
                        <button
                            className="primary"
                            disabled={busy || selectedStagedIds.length === 0}
                            onClick={() => handleBatch('approve_and_execute', selectedStagedIds)}
                        >
                            Approve &amp; Commit ({selectedStagedIds.length})
                        </button>
                        <button
                            className="ghost"
                            disabled={busy || selectedStagedIds.length === 0}
                            onClick={() => handleBatch('approve', selectedStagedIds)}
                        >
                            Approve Only
                        </button>
                        {selectedApprovedIds.length > 0 && (
                            <button
                                className="primary"
                                disabled={busy}
                                onClick={() => handleBatch('execute', selectedApprovedIds)}
                            >
                                Execute Approved ({selectedApprovedIds.length})
                            </button>
                        )}
                        <button
                            className="danger"
                            disabled={busy || selectedDroppableIds.length === 0}
                            onClick={() => handleBatch('drop', selectedDroppableIds)}
                        >
                            Drop ({selectedDroppableIds.length})
                        </button>
                    </div>
                </div>
            </div>

            {feedback && (
                <div className={feedback.kind === 'ok' ? 'banner-ok' : 'banner-error'}>
                    {feedback.text}
                </div>
            )}

            <div className="review-grid">
                <aside className="pane review-list">
                    <div className="pane-title">
                        <span>Side-Effect Staging Queue</span>
                        <span className="mono small">{filtered.length} shown</span>
                    </div>
                    <div className="list-scroll">
                        {filtered.length === 0 && (
                            <p className="empty-hint">
                                No {statusFilter === 'all' ? '' : `${statusFilter} `}side effects in the ledger.
                            </p>
                        )}
                        {filtered.map(entry => {
                            const key = entryKey(entry)
                            const isActive = activeEntry && entryKey(activeEntry) === key
                            const isChecked = selectedIds.has(key)
                            const risk = (entry.riskLevel || 'medium').toLowerCase()
                            return (
                                <div
                                    key={key}
                                    className={`ledger-card ${isActive ? 'active' : ''}`}
                                    onClick={() => setActiveId(key)}
                                >
                                    <div className="ledger-card-top">
                                        <input
                                            type="checkbox"
                                            checked={isChecked}
                                            onClick={e => e.stopPropagation()}
                                            onChange={() => toggleOne(key)}
                                        />
                                        <span className={`risk-badge ${risk}`}>{risk.toUpperCase()}</span>
                                        <span className="mono ledger-tool">{entry.toolName}</span>
                                        <span className={`status-tag ${entry.status}`}>{entry.status}</span>
                                    </div>
                                    <div className="ledger-card-sub">
                                        <span className="mono small">
                                            {[entry.httpMethod, entry.target].filter(Boolean).join(' ') || entry.classification || 'external_write'}
                                        </span>
                                        <span className="muted small">{formatTime(entry.updatedAtMs)}</span>
                                    </div>
                                    {entry.reason && <div className="ledger-card-reason small">{entry.reason}</div>}
                                </div>
                            )
                        })}
                    </div>
                </aside>

                <section className="pane review-detail">
                    {activeEntry ? (
                        <div className="review-detail-scroll">
                            <div className="review-detail-head">
                                <div>
                                    <div className="detail-title-row">
                                        <span className={`risk-badge ${(activeEntry.riskLevel || 'medium').toLowerCase()}`}>
                                            {(activeEntry.riskLevel || 'medium').toUpperCase()}
                                        </span>
                                        <strong className="mono">{activeEntry.toolName}</strong>
                                        <span className={`status-tag ${activeEntry.status}`}>{activeEntry.status}</span>
                                    </div>
                                    <div className="mono small muted" style={{ marginTop: 4 }}>
                                        Ledger ID: {activeEntry.id || '-'} · Key: {activeEntry.idempotencyKey}
                                    </div>
                                </div>

                                <div className="detail-actions">
                                    {activeEntry.status === 'staged' && (
                                        <>
                                            <button className="danger" disabled={busy} onClick={() => handleSingleDrop(activeEntry)}>
                                                Drop
                                            </button>
                                            <button className="ghost" disabled={busy} onClick={() => handleSingleApprove(activeEntry, false)}>
                                                Approve Only
                                            </button>
                                            <button className="primary" disabled={busy} onClick={() => handleSingleApprove(activeEntry, true)}>
                                                Approve &amp; Commit
                                            </button>
                                        </>
                                    )}
                                    {activeEntry.status === 'approved' && (
                                        <>
                                            <button className="danger" disabled={busy} onClick={() => handleSingleDrop(activeEntry)}>
                                                Drop
                                            </button>
                                            <button className="primary" disabled={busy} onClick={() => handleSingleExecute(activeEntry)}>
                                                Execute &amp; Commit
                                            </button>
                                        </>
                                    )}
                                    {activeEntry.status === 'committed' && (
                                        <button className="ghost" disabled={busy} onClick={() => handleSingleCompensate(activeEntry)}>
                                            Mark Compensated
                                        </button>
                                    )}
                                </div>
                            </div>

                            <div className="detail-meta-grid">
                                <div>
                                    <span className="muted small">Target / Method</span>
                                    <div className="mono">
                                        {[activeEntry.httpMethod, activeEntry.target].filter(Boolean).join(' ') || '-'}
                                    </div>
                                </div>
                                <div>
                                    <span className="muted small">Classification</span>
                                    <div className="mono">{activeEntry.classification || 'external_write'}</div>
                                </div>
                                <div>
                                    <span className="muted small">Principal (Tenant / Agent)</span>
                                    <div className="mono">
                                        {activeEntry.tenantId || '-'} / {activeEntry.agentId || '-'}
                                    </div>
                                </div>
                                <div>
                                    <span className="muted small">Session</span>
                                    <div>
                                        {activeEntry.sessionId ? (
                                            <button className="link-btn mono" onClick={() => onJumpSession(activeEntry.sessionId!)}>
                                                {activeEntry.sessionId}
                                            </button>
                                        ) : '-'}
                                    </div>
                                </div>
                                <div>
                                    <span className="muted small">Staged / Approved / Committed</span>
                                    <div className="mono small">
                                        {formatTime(activeEntry.stagedAtMs)} / {formatTime(activeEntry.approvedAtMs)} / {formatTime(activeEntry.committedAtMs)}
                                    </div>
                                </div>
                                <div>
                                    <span className="muted small">Reviewer &amp; Note</span>
                                    <div className="small">
                                        {activeEntry.reviewer ? `${activeEntry.reviewer}: ` : ''}
                                        {activeEntry.reviewNote || activeEntry.compensationNote || '-'}
                                    </div>
                                </div>
                            </div>

                            {activeEntry.reason && (
                                <div className="detail-block">
                                    <div className="detail-block-title">Interception Reason</div>
                                    <div className="detail-reason-box">{activeEntry.reason}</div>
                                </div>
                            )}

                            <div className="detail-block">
                                <div className="detail-block-title">Arguments Payload (Redacted)</div>
                                <pre className="detail-code">{prettyArgs(activeEntry.arguments)}</pre>
                            </div>

                            {activeEntry.result && (
                                <div className="detail-block">
                                    <div className="detail-block-title">
                                        Committed Execution Result {activeEntry.result.isError ? '(Error)' : '(OK)'}
                                    </div>
                                    <pre className={`detail-code ${activeEntry.result.isError ? 'err' : ''}`}>
                                        {activeEntry.result.content}
                                    </pre>
                                </div>
                            )}
                        </div>
                    ) : (
                        <div className="empty-state">
                            Select a staged external side effect on the left to inspect its payload and commit or drop it.
                        </div>
                    )}
                </section>
            </div>
        </div>
    )
}
