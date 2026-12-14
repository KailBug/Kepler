// Managed-mode Worker plugin for Kepler:
// Actively pulls tasks from keplerd -> restores Session -> binds and periodically renews lease -> drives AgentLoop.resume -> reports terminal task state.
// Requires zero changes to the Harness kernel; switches from "standalone mode" to "Kepler-managed mode" purely through plugin composition.

import { type Context, Service } from '@deepseek-ai/cordis'
import { Code, ConnectError } from '@connectrpc/connect'
import { hostname } from 'node:os'
import type {} from '@kepler/agent-loop'
import type {} from '@kepler/session'
import { fromProtoEvent, type WorkerRpcClient } from '@kepler/session-remote'
import type { WorkerTask } from '@kepler/protocol/connect'

export interface Config {
    workerId?: string
    runtime?: string
    version?: string
    capabilities?: string[]
    // Long-polling wait duration (milliseconds)
    waitTimeoutMs?: number
    // Lease renewal interval (milliseconds)
    renewIntervalMs?: number
    // Backoff duration after a polling error (milliseconds)
    errorBackoffMs?: number
    // When false, does not automatically start the background polling loop (unit tests can call ctx.worker.runOnce() directly)
    autoStart?: boolean
}

declare module '@deepseek-ai/cordis' {
    interface Context {
        worker: KeplerWorker
    }
}

function isStaleEpochError(error: unknown): boolean {
    return error instanceof ConnectError && error.code === Code.FailedPrecondition
}

function isTaskCancelledError(error: unknown): boolean {
    return error instanceof ConnectError && error.code === Code.Canceled
}

function isRetryableTaskError(error: unknown): boolean {
    if (error instanceof Error && (error as Error & { retryable?: boolean }).retryable) {
        return true
    }
    if (error instanceof ConnectError) {
        if (
            error.code === Code.Unavailable ||
            error.code === Code.DeadlineExceeded ||
            error.code === Code.ResourceExhausted ||
            error.code === Code.Unknown
        ) {
            return true
        }
        if (error.code !== Code.Internal) {
            return false
        }
    }
    const name = error instanceof Error ? error.name : ''
    if (name === 'LlmProtocolError') return true
    if (name === 'LlmApiError') {
        const status = (error as { status?: number }).status ?? 0
        return status === 429 || (status >= 500 && status <= 599)
    }
    const code = (error as { code?: number } | null)?.code
    if (code === 409 || code === 502 || code === 503 || code === 504 || code === -32001 || code === -32002) {
        return true
    }
    const msg = (error instanceof Error ? error.message : String(error)).toLowerCase()
    return msg.includes('fetch failed') ||
        msg.includes('econnrefused') ||
        msg.includes('econnreset') ||
        msg.includes('socket hang up') ||
        msg.includes('error posting to endpoint') ||
        msg.includes('temporarily unavailable') ||
        msg.includes('57p01') ||
        msg.includes('terminating connection') ||
        msg.includes('conn closed') ||
        msg.includes('connection closed') ||
        msg.includes('unexpected eof') ||
        msg.includes('429') ||
        msg.includes('rate limit') ||
        msg.includes('already in progress') ||
        msg.includes('stale lease epoch') ||
        msg.includes('-32002')
}

const sleep = (ms: number, signal: AbortSignal) => new Promise<void>((resolve) => {
    if (signal.aborted) return resolve()
    const timer = setTimeout(resolve, ms)
    signal.addEventListener('abort', () => {
        clearTimeout(timer)
        resolve()
    }, { once: true })
})

async function retryTransientRpc<T>(fn: () => Promise<T>, signal: AbortSignal, maxAttempts = 5): Promise<T> {
    let lastErr: unknown
    for (let attempt = 0; attempt < maxAttempts; attempt++) {
        try {
            return await fn()
        } catch (error) {
            lastErr = error
            if (signal.aborted || isStaleEpochError(error) || isTaskCancelledError(error) || !isRetryableTaskError(error)) {
                throw error
            }
            if (attempt + 1 >= maxAttempts) throw error
            await sleep(Math.min(800, 50 * Math.pow(2, attempt)), signal)
        }
    }
    throw lastErr
}

export class KeplerWorker extends Service {
    static inject = ['agentLoop', 'sessions', 'remoteSession']

    readonly workerId: string
    private runtime: string
    private version: string
    private capabilities: string[]
    private waitTimeoutMs: number
    private renewIntervalMs: number
    private errorBackoffMs: number
    private activeTasks = 0
    private activeTaskCancels = new Map<string, () => void>()
    private loopAbort = new AbortController()
    private loopDone: Promise<void> = Promise.resolve()

    constructor(ctx: Context, config: Config = {}) {
        super(ctx, 'worker')
        this.workerId = config.workerId ?? `harness-${hostname()}-${process.pid}`
        this.runtime = config.runtime ?? 'kepler-harness-ts'
        this.version = config.version ?? '0.1.0'
        this.capabilities = config.capabilities ?? ['default']
        this.waitTimeoutMs = config.waitTimeoutMs ?? 15_000
        this.renewIntervalMs = config.renewIntervalMs ?? 2_000
        this.errorBackoffMs = config.errorBackoffMs ?? 1_000

        if (config.autoStart !== false) {
            ctx.effect(() => {
                this.loopAbort = new AbortController()
                this.loopDone = this.runLoop(this.loopAbort.signal)
                return async () => {
                    this.loopAbort.abort()
                    await this.loopDone
                }
            })
        }
    }

    private get client(): WorkerRpcClient {
        return this.ctx.remoteSession.client
    }

    async register(): Promise<number> {
        const resp = await this.client.registerWorker({
            workerId: this.workerId,
            runtime: this.runtime,
            version: this.version,
            capabilities: this.capabilities,
        })
        return Number(resp.heartbeatIntervalMs) || 10_000
    }

    async sendHeartbeat(): Promise<string[]> {
        const resp = await this.client.heartbeat({
            workerId: this.workerId,
            activeTasks: this.activeTasks,
        })
        const cancelIds = resp.cancelTaskIds ?? []
        for (const taskId of cancelIds) {
            this.activeTaskCancels.get(taskId)?.()
        }
        return cancelIds
    }

    // Pulls and executes a single task; returns false if no task is available, or true after executing one.
    async runOnce(signal?: AbortSignal): Promise<boolean> {
        const resp = await this.client.acquireTask({
            workerId: this.workerId,
            capabilities: this.capabilities,
            waitTimeoutMs: this.waitTimeoutMs,
        }, { signal })
        if (!resp.task) return false
        await this.executeTask(resp.task, signal)
        return true
    }

    async executeTask(task: WorkerTask, parentSignal?: AbortSignal): Promise<void> {
        const logger = this.ctx.logger('worker')
        if (!task.lease) throw new Error(`task "${task.taskId}" missing lease`)
        const { leaseId, epoch } = task.lease

        const taskAbort = new AbortController()
        const onParentAbort = () => taskAbort.abort(parentSignal?.reason)
        parentSignal?.addEventListener('abort', onParentAbort, { once: true })

        const unbindLease = this.ctx.remoteSession.bindLease(task.sessionId, {
            leaseId,
            epoch,
            agentId: task.agentId || undefined,
        })
        let leaseLost = false
        let cancelledByServer = false
        const triggerServerCancel = (reason: unknown) => {
            if (cancelledByServer) return
            cancelledByServer = true
            logger.info('cancel requested for task %s (epoch=%s), aborting', task.taskId, epoch.toString())
            taskAbort.abort(reason)
        }
        this.activeTaskCancels.set(task.taskId, () => triggerServerCancel(new Error('task cancelled by server')))

        const ttlMs = Number(task.lease.expiresAtMs) - Date.now()
        const effectiveRenewMs = ttlMs > 0
            ? Math.min(this.renewIntervalMs, Math.max(300, Math.floor(ttlMs / 3)))
            : this.renewIntervalMs
        const renewTimer = setInterval(async () => {
            if (taskAbort.signal.aborted) return
            try {
                const renewResp = await this.client.renewLease({ taskId: task.taskId, leaseId, epoch })
                if (renewResp.cancelRequested) {
                    triggerServerCancel(new Error('task cancelled by server'))
                }
            } catch (error) {
                if (isTaskCancelledError(error)) {
                    triggerServerCancel(error)
                } else if (isStaleEpochError(error)) {
                    leaseLost = true
                    logger.warn('lease lost for task %s (epoch=%s), aborting', task.taskId, epoch.toString())
                    taskAbort.abort(error)
                } else {
                    logger.warn('renewLease failed for task %s: %s', task.taskId, error instanceof Error ? error.message : String(error))
                }
            }
        }, effectiveRenewMs)
        renewTimer.unref?.()

        this.activeTasks++
        const run = async () => {
            const localEvents = task.events.map(fromProtoEvent)
            const session = this.ctx.sessions.restore(task.sessionId, localEvents)
            logger.info('executing task %s (session=%s, epoch=%s, events=%d)', task.taskId, task.sessionId, epoch.toString(), localEvents.length)

            const result = await this.ctx.agentLoop.resume(session, taskAbort.signal)
            if (leaseLost || cancelledByServer) return

            if (result.status === 'suspended') {
                const pending = session.pendingApprovals().at(-1)
                await retryTransientRpc(() => this.client.suspendTask({
                    taskId: task.taskId,
                    leaseId,
                    epoch,
                    reason: pending?.reason ?? 'waiting for approval',
                }), taskAbort.signal)
            } else if (result.status === 'cancelled') {
                await this.client.failTask({
                    taskId: task.taskId,
                    leaseId,
                    epoch,
                    error: 'worker cancelled locally',
                    retryable: Boolean(parentSignal?.aborted),
                }).catch(() => {})
            } else {
                await retryTransientRpc(() => this.client.completeTask({ taskId: task.taskId, leaseId, epoch }), taskAbort.signal)
            }
        }

        try {
            const telemetry = this.ctx.get('telemetry') as any
            if (telemetry?.withTraceparent) {
                await telemetry.withTraceparent(task.traceparent || undefined, 'kepler.worker.execute_task', {
                    'kepler.worker_id': this.workerId,
                    'kepler.session_id': task.sessionId,
                    'kepler.task_id': task.taskId,
                    'kepler.turn_id': task.turnId,
                    'kepler.lease_epoch': Number(epoch),
                }, run)
            } else {
                await run()
            }
        } catch (error) {
            if (cancelledByServer || isTaskCancelledError(error)) {
                logger.info('task %s stopped after cancellation', task.taskId)
                return
            }
            if (leaseLost || isStaleEpochError(error)) {
                logger.warn('task %s aborted due to stale lease epoch', task.taskId)
                return
            }
            const message = error instanceof Error ? error.message : String(error)
            const retryable = isRetryableTaskError(error)
            logger.warn('task %s failed (retryable=%s): %s', task.taskId, String(retryable), message)
            await this.client.failTask({
                taskId: task.taskId,
                leaseId,
                epoch,
                error: message,
                retryable,
            }).catch(() => {})
        } finally {
            this.activeTasks--
            this.activeTaskCancels.delete(task.taskId)
            clearInterval(renewTimer)
            unbindLease()
            parentSignal?.removeEventListener('abort', onParentAbort)
        }
    }

    private async runLoop(signal: AbortSignal): Promise<void> {
        const logger = this.ctx.logger('worker')
        let heartbeatTimer: ReturnType<typeof setInterval> | undefined

        while (!signal.aborted) {
            try {
                const intervalMs = await this.register()
                logger.info('registered worker %s with Kepler (heartbeat=%dms)', this.workerId, intervalMs)
                heartbeatTimer = setInterval(() => {
                    this.sendHeartbeat().catch(() => {})
                }, intervalMs)
                heartbeatTimer.unref?.()
                break
            } catch (error) {
                if (signal.aborted) return
                logger.warn('registerWorker failed, retrying: %s', error instanceof Error ? error.message : String(error))
                await sleep(this.errorBackoffMs, signal)
            }
        }

        try {
            while (!signal.aborted) {
                try {
                    await this.runOnce(signal)
                } catch (error) {
                    if (signal.aborted) return
                    logger.warn('worker poll error, backing off: %s', error instanceof Error ? error.message : String(error))
                    await sleep(this.errorBackoffMs, signal)
                }
            }
        } finally {
            if (heartbeatTimer) clearInterval(heartbeatTimer)
        }
    }
}

export default KeplerWorker
