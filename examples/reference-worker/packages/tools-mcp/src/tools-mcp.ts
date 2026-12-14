// MCP tool bridge plugin: depends on @kepler/tools (composition, not inheritance) and uses the official @modelcontextprotocol/sdk
// to connect to a remote MCP Gateway (Streamable HTTP), automatically discovering tools and registering them in ctx.tools.
// Propagates idempotencyKey / sessionId / turnId / toolCallId via JSON-RPC _meta on invocation,
// and maps gateway-declared requireApproval / destructiveHint metadata to Harness's HITL approval suspension mechanism.

import { type Context, Service } from '@deepseek-ai/cordis'
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js'
import type {} from '@kepler/tools'
import { z } from 'zod'

export const ConfigSchema = z.object({
    url: z.string().url().refine(
        value => value.startsWith('http://') || value.startsWith('https://'),
        'MCP server URL must start with http:// or https://',
    ),
    clientName: z.string().min(1).default('kepler-harness'),
    clientVersion: z.string().min(1).default('0.1.0'),
    headers: z.record(z.string()).optional(),
    toolPrefix: z.string().default(''),
})

export type Config = z.input<typeof ConfigSchema>
export type ResolvedConfig = z.output<typeof ConfigSchema>

const ToolMetaSchema = z.object({
    requireApproval: z.boolean().optional(),
}).passthrough()

const TextContentSchema = z.object({
    type: z.literal('text'),
    text: z.string(),
})

declare module '@deepseek-ai/cordis' {
    interface Context {
        mcpTools: McpTools
    }
}

export class McpTools extends Service {
    static inject = ['tools']

    readonly config: ResolvedConfig
    private client: Client | null = null
    private transport: StreamableHTTPClientTransport | null = null
    private unregisterFns: (() => void)[] = []
    private toolNames: string[] = []

    constructor(ctx: Context, rawConfig: Config) {
        super(ctx, 'mcpTools')
        this.config = ConfigSchema.parse(rawConfig)
    }

    async [Service.init]() {
        const logger = this.ctx.logger('tools-mcp')
        const transport = new StreamableHTTPClientTransport(new URL(this.config.url), {
            requestInit: this.config.headers ? { headers: this.config.headers } : undefined,
        })
        const client = new Client(
            { name: this.config.clientName, version: this.config.clientVersion },
            { capabilities: {} },
        )

        await client.connect(transport)
        this.transport = transport
        this.client = client

        this.ctx.effect(() => async () => {
            this.clearRegistered()
            const activeClient = this.client
            this.client = null
            this.transport = null
            if (activeClient) await activeClient.close().catch(() => {})
        })

        const names = await this.refresh()
        logger.info('connected to MCP Gateway %s, registered tools: %s', this.config.url, names.join(', ') || '(none)')
    }

    registeredTools(): string[] {
        return [...this.toolNames]
    }

    // Re-fetches the tool list from the remote MCP server and syncs it into ctx.tools.
    async refresh(): Promise<string[]> {
        if (!this.client) throw new Error('MCP client is not connected')
        const { tools } = await this.client.listTools()
        this.clearRegistered()

        for (const remote of tools) {
            const localName = `${this.config.toolPrefix}${remote.name}`
            const meta = ToolMetaSchema.safeParse(remote._meta).data
            const requireApproval = Boolean(meta?.requireApproval || remote.annotations?.destructiveHint)
            const parameters = (remote.inputSchema && typeof remote.inputSchema === 'object')
                ? remote.inputSchema
                : { type: 'object', properties: {} }

            const unregister = this.ctx.tools.register({
                name: localName,
                description: remote.description ?? '',
                parameters,
                requireApproval,
                execute: async (args, exec) => {
                    if (!this.client) throw new Error('MCP client disconnected')
                    const idempotencyKey = exec.sessionId && exec.toolCallId
                        ? `${exec.sessionId}:${exec.toolCallId}`
                        : undefined
                    const metaPayload: Record<string, unknown> = {}
                    if (idempotencyKey) metaPayload.idempotencyKey = idempotencyKey
                    if (exec.sessionId) metaPayload.sessionId = exec.sessionId
                    if (exec.turnId) metaPayload.turnId = exec.turnId
                    if (exec.toolCallId) metaPayload.toolCallId = exec.toolCallId
                    const lease = exec.sessionId
                        ? (this.ctx.get('remoteSession') as any)?.getLease?.(exec.sessionId)
                        : undefined
                    if (lease?.epoch !== undefined) metaPayload.leaseEpoch = Number(lease.epoch)
                    if (lease?.agentId) metaPayload.agentId = String(lease.agentId)
                    if (lease?.tenant) metaPayload.tenant = String(lease.tenant)
                    const traceparent = (this.ctx.get('telemetry') as any)?.currentTraceparent?.()
                    if (traceparent) metaPayload.traceparent = traceparent

                    exec.signal?.throwIfAborted()
                    const result = await callToolWithRetry(
                        this.client,
                        {
                            name: remote.name,
                            arguments: (args && typeof args === 'object' && !Array.isArray(args)) ? args : {},
                            ...(Object.keys(metaPayload).length ? { _meta: metaPayload } : {}),
                        },
                        exec.signal,
                        Boolean(idempotencyKey),
                    )
                    exec.signal?.throwIfAborted()

                    const text = extractToolText(result)
                    if ('isError' in result && result.isError) {
                        throw new Error(text || `MCP tool "${remote.name}" failed`)
                    }
                    return text
                },
            })
            this.unregisterFns.push(unregister)
            this.toolNames.push(localName)
        }
        return this.registeredTools()
    }

    private clearRegistered() {
        for (const unregister of this.unregisterFns) unregister()
        this.unregisterFns = []
        this.toolNames = []
    }
}

function isTransientMcpError(err: unknown): boolean {
    const code = (err as { code?: number } | null)?.code
    if (code === 409 || code === 502 || code === 503 || code === 504 || code === -32001) {
        return true
    }
    const msg = (err instanceof Error ? err.message : String(err)).toLowerCase()
    return msg.includes('already in progress') ||
        msg.includes('-32001') ||
        msg.includes('error posting to endpoint') ||
        msg.includes('temporarily unavailable') ||
        msg.includes('fetch failed') ||
        msg.includes('econnrefused') ||
        msg.includes('econnreset') ||
        msg.includes('socket hang up') ||
        msg.includes('57p01') ||
        msg.includes('terminating connection') ||
        msg.includes('conn closed') ||
        msg.includes('connection closed') ||
        msg.includes('unexpected eof') ||
        msg.includes('broken pipe') ||
        msg.includes('http 502') ||
        msg.includes('http 503') ||
        msg.includes('http 504')
}

function isStaleEpochMcpError(err: unknown): boolean {
    const msg = (err instanceof Error ? err.message : String(err)).toLowerCase()
    return msg.includes('-32002') || msg.includes('stale lease epoch')
}

async function callToolWithRetry(
    client: Client,
    params: { name: string; arguments: Record<string, unknown>; _meta?: Record<string, unknown> },
    signal: AbortSignal | undefined,
    hasIdempotencyKey: boolean,
): Promise<Record<string, unknown>> {
    const maxAttempts = hasIdempotencyKey ? 8 : 1
    let lastErr: unknown
    for (let attempt = 0; attempt < maxAttempts; attempt++) {
        signal?.throwIfAborted()
        try {
            return await client.callTool(
                params,
                undefined,
                signal ? { signal } : undefined,
            ) as Record<string, unknown>
        } catch (err) {
            if (signal?.aborted) throw err
            lastErr = err
            if (isStaleEpochMcpError(err)) {
                const fatal = err instanceof Error ? err : new Error(String(err))
                ;(fatal as Error & { fatal?: boolean; retryable?: boolean }).fatal = true
                ;(fatal as Error & { fatal?: boolean; retryable?: boolean }).retryable = true
                throw fatal
            }
            if (!isTransientMcpError(err)) {
                throw err
            }
            if (attempt + 1 >= maxAttempts) {
                const fatal = err instanceof Error ? err : new Error(String(err))
                ;(fatal as Error & { fatal?: boolean; retryable?: boolean }).fatal = true
                ;(fatal as Error & { fatal?: boolean; retryable?: boolean }).retryable = true
                throw fatal
            }
            const delayMs = Math.min(1000, 100 * Math.pow(2, attempt))
            await new Promise<void>((resolve, reject) => {
                const timer = setTimeout(() => {
                    signal?.removeEventListener('abort', onAbort)
                    resolve()
                }, delayMs)
                const onAbort = () => {
                    clearTimeout(timer)
                    reject(signal?.reason ?? new Error('aborted'))
                }
                signal?.addEventListener('abort', onAbort, { once: true })
            })
        }
    }
    throw lastErr
}

function extractToolText(result: Record<string, unknown>): string {
    if (Array.isArray(result.content)) {
        const parts: string[] = []
        for (const block of result.content) {
            const parsed = TextContentSchema.safeParse(block)
            if (parsed.success) parts.push(parsed.data.text)
            else parts.push(JSON.stringify(block))
        }
        return parts.join('\n')
    }
    if ('toolResult' in result) {
        return typeof result.toolResult === 'string' ? result.toolResult : JSON.stringify(result.toolResult)
    }
    return ''
}

export default McpTools
