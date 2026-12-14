import type { Context } from '@deepseek-ai/cordis'
import type { GenerateOptions, LlmAdapter, Message, StreamChunk, ToolCall } from '@kepler/llm'

export interface ModelCapabilities {
    // Whether SSE streaming output is supported; when false, uses non-streaming JSON (stream: false) (default: true)
    streaming?: boolean
    // Whether OpenAI function tool calling is supported; when false, tools are omitted from the request body (default: true)
    toolCalling?: boolean
    // Whether to include thinking: { type: 'disabled' } when sending tools (DeepSeek reasoning model compatibility, default: false)
    disableThinkingOnTools?: boolean
    // Whether streaming requests include stream_options: { include_usage: true } (default: false to avoid rejection by some compatible providers)
    includeUsage?: boolean
    // Whether to validate that tool_calls.function.arguments is a valid JSON object to catch truncated arguments (default: true)
    validateToolArguments?: boolean
}

export interface RetryConfig {
    // Maximum number of retries (excluding the initial request, default: 2)
    maxRetries?: number
    // Initial exponential backoff delay in milliseconds (default: 150)
    baseDelayMs?: number
    // Maximum backoff delay in milliseconds, including Retry-After cap (default: 10_000)
    maxDelayMs?: number
    // Whether to retry on HTTP 429 (automatically honors Retry-After, default: true)
    retryOn429?: boolean
    // Whether to retry on transient HTTP 500/502/503/504 errors (default: true)
    retryOn5xx?: boolean
    // Whether to automatically retry on premature stream EOF / malformed JSON / truncated tool arguments before any chunk is emitted (default: false)
    retryOnProtocolError?: boolean
    // Random jitter ratio for backoff (0-1, default: 0.1)
    jitterRatio?: number
}

export type MalformedSseMode = 'error' | 'skip'

export type LlmProtocolErrorCode =
    | 'empty_body'
    | 'stream_eof'
    | 'stream_error'
    | 'malformed_json'
    | 'invalid_tool_call'
    | 'incomplete_tool_call'
    | 'malformed_tool_args'
    | 'tool_call_interrupted'

export interface OpenAICompatibleConfig {
    baseURL: string
    apiKey?: string
    model: string
    provider?: string
    label?: string
    headers?: Record<string, string>
    getHeaders?: () => Record<string, string> | undefined
    capabilities?: ModelCapabilities
    retry?: RetryConfig
    malformedSseMode?: MalformedSseMode
    extraBody?: Record<string, unknown>
}

export interface ResolvedOpenAICompatibleConfig {
    baseURL: string
    apiKey: string
    model: string
    provider: string
    label: string
    headers: Record<string, string>
    getHeaders?: () => Record<string, string> | undefined
    capabilities: Required<ModelCapabilities>
    retry: Required<RetryConfig>
    malformedSseMode: MalformedSseMode
    extraBody?: Record<string, unknown>
}

export class LlmApiError extends Error {
    readonly status: number
    readonly body: string
    readonly retryAfter: string | null

    constructor(label: string, status: number, body: string, retryAfter: string | null = null) {
        super(`${label} API ${status}: ${body}`)
        this.name = 'LlmApiError'
        this.status = status
        this.body = body
        this.retryAfter = retryAfter
    }
}

export class LlmProtocolError extends Error {
    readonly code: LlmProtocolErrorCode

    constructor(code: LlmProtocolErrorCode, message: string, options?: ErrorOptions) {
        super(message, options)
        this.name = 'LlmProtocolError'
        this.code = code
    }
}

export const name = 'llm-openai'
export const inject = ['llm']

const DEFAULT_CAPABILITIES: Required<ModelCapabilities> = {
    streaming: true,
    toolCalling: true,
    disableThinkingOnTools: false,
    includeUsage: false,
    validateToolArguments: true,
}

const DEFAULT_RETRY: Required<RetryConfig> = {
    maxRetries: 2,
    baseDelayMs: 150,
    maxDelayMs: 10_000,
    retryOn429: true,
    retryOn5xx: true,
    retryOnProtocolError: false,
    jitterRatio: 0.1,
}

const RETRYABLE_5XX = new Set([500, 502, 503, 504])

export function toWireMessage(message: Message) {
    if (message.role === 'tool') {
        return { role: 'tool', content: message.content, tool_call_id: message.toolCallId }
    }
    if (message.role === 'assistant' && message.toolCalls?.length) {
        return {
            role: 'assistant',
            content: message.content,
            tool_calls: message.toolCalls.map(call => ({
                id: call.id,
                type: 'function',
                function: { name: call.name, arguments: call.arguments },
            })),
        }
    }
    return { role: message.role, content: message.content }
}

export function parseRetryAfterMs(headerValue: string | null, nowMs = Date.now()): number | null {
    if (!headerValue) return null
    const trimmed = headerValue.trim()
    if (!trimmed) return null

    const seconds = Number(trimmed)
    if (Number.isFinite(seconds) && seconds >= 0) {
        return Math.ceil(seconds * 1000)
    }

    const parsedDate = Date.parse(trimmed)
    if (Number.isFinite(parsedDate)) {
        return Math.max(0, parsedDate - nowMs)
    }
    return null
}

function computeBackoffMs(attempt: number, retry: Required<RetryConfig>, retryAfterHeader: string | null): number {
    const retryAfterMs = parseRetryAfterMs(retryAfterHeader)
    if (retryAfterMs !== null) {
        return Math.min(retryAfterMs, retry.maxDelayMs)
    }
    const base = Math.min(retry.maxDelayMs, retry.baseDelayMs * 2 ** attempt)
    const jitter = retry.jitterRatio > 0 ? Math.floor(base * retry.jitterRatio * Math.random()) : 0
    return Math.min(retry.maxDelayMs, base + jitter)
}

function sleepWithAbort(delayMs: number, signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted()
    if (delayMs <= 0) return Promise.resolve()
    return new Promise((resolve, reject) => {
        const onAbort = () => {
            clearTimeout(timer)
            reject(signal?.reason ?? new DOMException('The operation was aborted.', 'AbortError'))
        }
        const timer = setTimeout(() => {
            signal?.removeEventListener('abort', onAbort)
            resolve()
        }, delayMs)
        signal?.addEventListener('abort', onAbort, { once: true })
    })
}

function truncateSnippet(raw: string, maxLen = 120): string {
    const singleLine = raw.replace(/\s+/g, ' ').trim()
    return singleLine.length > maxLen ? `${singleLine.slice(0, maxLen)}…` : singleLine
}

function finalizeToolCall(call: ToolCall, label: string, validateToolArguments: boolean): ToolCall {
    if (!call.id || !call.name) {
        throw new LlmProtocolError('incomplete_tool_call', `Incomplete ${label} tool call`)
    }
    const rawArgs = call.arguments.trim()
    if (!rawArgs) {
        return { ...call, arguments: '{}' }
    }
    if (validateToolArguments) {
        let parsed: unknown
        try {
            parsed = JSON.parse(rawArgs)
        } catch (error) {
            const detail = error instanceof Error ? error.message : String(error)
            throw new LlmProtocolError(
                'malformed_tool_args',
                `${label} malformed tool call arguments for "${call.name}": ${detail} (raw: ${truncateSnippet(rawArgs)})`,
                { cause: error },
            )
        }
        if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
            throw new LlmProtocolError(
                'malformed_tool_args',
                `${label} tool call arguments for "${call.name}" must be a JSON object (raw: ${truncateSnippet(rawArgs)})`,
            )
        }
    }
    return call
}

// OpenAI-compatible SSE stream parser: handles cross-chunk framing, UTF-8 multi-byte boundaries, abort cancellation, and malformed JSON tolerance.
async function* readEvents(
    body: ReadableStream<Uint8Array>,
    label: string,
    malformedSseMode: MalformedSseMode,
    signal?: AbortSignal,
): AsyncIterable<Record<string, any>> {
    const reader = body.getReader()
    const decoder = new TextDecoder()
    let buffer = ''
    const onAbort = () => {
        reader.cancel(signal?.reason).catch(() => {})
    }
    signal?.addEventListener('abort', onAbort, { once: true })
    try {
        while (true) {
            signal?.throwIfAborted()
            const { value, done } = await reader.read()
            signal?.throwIfAborted()
            buffer += done ? decoder.decode() : decoder.decode(value, { stream: true })
            const lines = buffer.split('\n')
            buffer = done ? '' : lines.pop()!
            for (const rawLine of lines) {
                const line = rawLine.replace(/\r$/, '')
                if (!line.startsWith('data:')) continue
                const data = line.slice(5).trim()
                if (data === '[DONE]') return
                if (!data) continue
                let parsed: unknown
                try {
                    parsed = JSON.parse(data)
                } catch (error) {
                    if (malformedSseMode === 'skip') continue
                    const detail = error instanceof Error ? error.message : String(error)
                    throw new LlmProtocolError(
                        'malformed_json',
                        `${label} stream malformed JSON: ${detail} (frame: ${truncateSnippet(data)})`,
                        { cause: error },
                    )
                }
                if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
                    if (malformedSseMode === 'skip') continue
                    throw new LlmProtocolError(
                        'malformed_json',
                        `${label} stream expected JSON object frame (frame: ${truncateSnippet(data)})`,
                    )
                }
                yield parsed as Record<string, any>
            }
            if (done) {
                throw new LlmProtocolError('stream_eof', `${label} stream ended before [DONE]`)
            }
        }
    } finally {
        signal?.removeEventListener('abort', onAbort)
        try {
            await reader.cancel()
        } finally {
            reader.releaseLock()
        }
    }
}

export class OpenAICompatibleAdapter implements LlmAdapter {
    readonly config: ResolvedOpenAICompatibleConfig

    constructor(config: OpenAICompatibleConfig) {
        if (!config?.baseURL?.trim()) throw new Error('OpenAI-compatible baseURL is required')
        if (!config?.model?.trim()) throw new Error('OpenAI-compatible model is required')

        const maxRetries = Math.max(0, Math.floor(config.retry?.maxRetries ?? DEFAULT_RETRY.maxRetries))
        const baseDelayMs = Math.max(0, config.retry?.baseDelayMs ?? DEFAULT_RETRY.baseDelayMs)
        const maxDelayMs = Math.max(baseDelayMs, config.retry?.maxDelayMs ?? DEFAULT_RETRY.maxDelayMs)
        const jitterRatio = Math.min(1, Math.max(0, config.retry?.jitterRatio ?? DEFAULT_RETRY.jitterRatio))

        this.config = {
            baseURL: config.baseURL.trim().replace(/\/+$/, ''),
            apiKey: config.apiKey?.trim() ?? '',
            model: config.model.trim(),
            provider: config.provider?.trim() || 'openai',
            label: config.label?.trim() || 'OpenAI',
            headers: { ...(config.headers ?? {}) },
            getHeaders: config.getHeaders,
            capabilities: {
                ...DEFAULT_CAPABILITIES,
                ...config.capabilities,
            },
            retry: {
                maxRetries,
                baseDelayMs,
                maxDelayMs,
                retryOn429: config.retry?.retryOn429 ?? DEFAULT_RETRY.retryOn429,
                retryOn5xx: config.retry?.retryOn5xx ?? DEFAULT_RETRY.retryOn5xx,
                retryOnProtocolError: config.retry?.retryOnProtocolError ?? DEFAULT_RETRY.retryOnProtocolError,
                jitterRatio,
            },
            malformedSseMode: config.malformedSseMode ?? 'error',
            extraBody: config.extraBody,
        }
    }

    private endpoint(): string {
        return this.config.baseURL.endsWith('/chat/completions')
            ? this.config.baseURL
            : `${this.config.baseURL}/chat/completions`
    }

    private buildHeaders(): Record<string, string> {
        const headers: Record<string, string> = {
            'Content-Type': 'application/json',
        }
        if (this.config.apiKey) {
            headers.Authorization = `Bearer ${this.config.apiKey}`
        }
        for (const [key, value] of Object.entries(this.config.headers)) {
            if (value !== undefined) headers[key] = value
        }
        const dynamic = this.config.getHeaders?.()
        if (dynamic) {
            for (const [key, value] of Object.entries(dynamic)) {
                if (value !== undefined) headers[key] = value
            }
        }
        return headers
    }

    private buildRequestBody(options: GenerateOptions): string {
        const { capabilities } = this.config
        const tools = capabilities.toolCalling && options.tools?.length
            ? options.tools.map(tool => ({ type: 'function', function: tool }))
            : undefined
        const payload: Record<string, unknown> = {
            ...(this.config.extraBody ?? {}),
            model: options.model ?? this.config.model,
            stream: capabilities.streaming,
            messages: options.messages.map(toWireMessage),
            tools,
            thinking: tools && capabilities.disableThinkingOnTools ? { type: 'disabled' } : undefined,
            stream_options: capabilities.streaming && capabilities.includeUsage
                ? { include_usage: true }
                : undefined,
        }
        return JSON.stringify(payload)
    }

    private isRetryableStatus(status: number): boolean {
        if (status === 429) return this.config.retry.retryOn429
        if (RETRYABLE_5XX.has(status)) return this.config.retry.retryOn5xx
        return false
    }

    async *stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
        const { label, retry, capabilities } = this.config
        const endpoint = this.endpoint()
        const body = this.buildRequestBody(options)

        for (let attempt = 0; ; attempt++) {
            options.signal?.throwIfAborted()
            let emittedAnyChunk = false
            try {
                const response = await fetch(endpoint, {
                    method: 'POST',
                    headers: this.buildHeaders(),
                    signal: options.signal,
                    body,
                })

                if (!response.ok) {
                    const retryAfter = response.headers.get('retry-after')
                    const errorText = await response.text().catch(() => '')
                    if (this.isRetryableStatus(response.status) && attempt < retry.maxRetries && !options.signal?.aborted) {
                        const delayMs = computeBackoffMs(attempt, retry, retryAfter)
                        await sleepWithAbort(delayMs, options.signal)
                        continue
                    }
                    throw new LlmApiError(label, response.status, errorText, retryAfter)
                }

                const contentType = response.headers.get('content-type')?.toLowerCase() ?? ''
                const useJsonResponse = !capabilities.streaming || contentType.includes('application/json')

                if (useJsonResponse) {
                    for (const chunk of await this.readJsonCompletion(response)) {
                        emittedAnyChunk = true
                        yield chunk
                    }
                    return
                }

                if (!response.body) {
                    throw new LlmProtocolError('empty_body', `${label} API returned an empty response body`)
                }

                const calls = new Map<number, ToolCall>()
                for await (const event of readEvents(response.body, label, this.config.malformedSseMode, options.signal)) {
                    if (event.error) {
                        throw new LlmProtocolError('stream_error', `${label} stream: ${event.error.message ?? 'unknown error'}`)
                    }
                    const choice = event.choices?.[0]
                    const delta = choice?.delta
                    if (typeof delta?.content === 'string' && delta.content.length > 0) {
                        emittedAnyChunk = true
                        yield { type: 'text', text: delta.content }
                    }
                    for (const part of delta?.tool_calls ?? []) {
                        if (!Number.isInteger(part.index) || part.index < 0) {
                            throw new LlmProtocolError('invalid_tool_call', `Invalid ${label} tool call index`)
                        }
                        const call = calls.get(part.index) ?? { id: '', name: '', arguments: '' }
                        if (part.id) call.id = part.id
                        call.name += part.function?.name ?? ''
                        call.arguments += part.function?.arguments ?? ''
                        calls.set(part.index, call)
                    }
                    if (calls.size && choice?.finish_reason && choice.finish_reason !== 'tool_calls') {
                        throw new LlmProtocolError(
                            'tool_call_interrupted',
                            `${label} tool call interrupted: ${choice.finish_reason}`,
                        )
                    }
                }

                const finalizedCalls: ToolCall[] = []
                for (const index of [...calls.keys()].sort((a, b) => a - b)) {
                    finalizedCalls.push(finalizeToolCall(calls.get(index)!, label, capabilities.validateToolArguments))
                }
                for (const call of finalizedCalls) {
                    emittedAnyChunk = true
                    yield { type: 'tool-call', call }
                }
                return
            } catch (error) {
                if (
                    error instanceof LlmProtocolError
                    && !emittedAnyChunk
                    && retry.retryOnProtocolError
                    && attempt < retry.maxRetries
                    && !options.signal?.aborted
                ) {
                    const delayMs = computeBackoffMs(attempt, retry, null)
                    await sleepWithAbort(delayMs, options.signal)
                    continue
                }
                throw error
            }
        }
    }

    private async readJsonCompletion(response: Response): Promise<StreamChunk[]> {
        const { label, capabilities } = this.config
        const rawText = await response.text()
        if (!rawText.trim()) {
            throw new LlmProtocolError('empty_body', `${label} API returned an empty response body`)
        }
        let payload: any
        try {
            payload = JSON.parse(rawText)
        } catch (error) {
            const detail = error instanceof Error ? error.message : String(error)
            throw new LlmProtocolError(
                'malformed_json',
                `${label} API returned malformed JSON: ${detail} (body: ${truncateSnippet(rawText)})`,
                { cause: error },
            )
        }
        if (payload?.error) {
            throw new LlmProtocolError('stream_error', `${label} API error: ${payload.error.message ?? 'unknown error'}`)
        }
        const message = payload?.choices?.[0]?.message
        if (!message || typeof message !== 'object') {
            throw new LlmProtocolError('malformed_json', `${label} API returned missing choices[0].message`)
        }

        const chunks: StreamChunk[] = []
        if (typeof message.content === 'string' && message.content.length > 0) {
            chunks.push({ type: 'text', text: message.content })
        }
        const rawCalls = Array.isArray(message.tool_calls) ? message.tool_calls : []
        for (const rawCall of rawCalls) {
            const call: ToolCall = {
                id: typeof rawCall?.id === 'string' ? rawCall.id : '',
                name: typeof rawCall?.function?.name === 'string' ? rawCall.function.name : '',
                arguments: typeof rawCall?.function?.arguments === 'string' ? rawCall.function.arguments : '',
            }
            chunks.push({
                type: 'tool-call',
                call: finalizeToolCall(call, label, capabilities.validateToolArguments),
            })
        }
        return chunks
    }
}

export function openAIConfigFromEnv(env: NodeJS.ProcessEnv): OpenAICompatibleConfig | null {
    const requestedProvider = env.LLM_PROVIDER?.trim().toLowerCase()
    const mockUrl = env.KEPLER_MOCKLLM_URL?.trim()
    const openaiUrl = env.OPENAI_BASE_URL?.trim()
    const openaiKey = env.OPENAI_API_KEY?.trim()

    if (requestedProvider === 'deepseek') return null

    const isMock = requestedProvider === 'mock' || (!requestedProvider && Boolean(mockUrl))
    const isOpenAI = requestedProvider === 'openai' || (!requestedProvider && Boolean(openaiUrl || openaiKey))
    if (!isMock && !isOpenAI) return null

    const baseURL = isMock
        ? (mockUrl || openaiUrl || 'http://127.0.0.1:8089/v1')
        : (openaiUrl || 'https://api.openai.com/v1')
    const model = env.OPENAI_MODEL?.trim() || (isMock ? 'mock-two-step-tools' : 'gpt-4o-mini')
    const headers: Record<string, string> = {}
    if (env.KEPLER_MOCKLLM_SCENARIO?.trim()) {
        headers['X-Mock-Scenario'] = env.KEPLER_MOCKLLM_SCENARIO.trim()
    }

    const parseOptionalInt = (raw?: string): number | undefined => {
        if (!raw?.trim()) return undefined
        const n = Number(raw.trim())
        return Number.isFinite(n) ? n : undefined
    }

    return {
        provider: isMock ? 'mock' : 'openai',
        label: isMock ? 'MockLLM' : 'OpenAI',
        baseURL,
        apiKey: openaiKey,
        model,
        headers: Object.keys(headers).length ? headers : undefined,
        capabilities: {
            streaming: env.OPENAI_STREAMING?.trim().toLowerCase() !== 'false',
            toolCalling: env.OPENAI_TOOL_CALLING?.trim().toLowerCase() !== 'false',
            disableThinkingOnTools: env.OPENAI_DISABLE_THINKING_ON_TOOLS?.trim().toLowerCase() === 'true',
            includeUsage: env.OPENAI_INCLUDE_USAGE?.trim().toLowerCase() === 'true',
            validateToolArguments: env.OPENAI_VALIDATE_TOOL_ARGUMENTS?.trim().toLowerCase() !== 'false',
        },
        retry: {
            maxRetries: parseOptionalInt(env.OPENAI_MAX_RETRIES),
            baseDelayMs: parseOptionalInt(env.OPENAI_RETRY_BASE_DELAY_MS),
            maxDelayMs: parseOptionalInt(env.OPENAI_RETRY_MAX_DELAY_MS),
            retryOnProtocolError: env.OPENAI_RETRY_ON_PROTOCOL_ERROR?.trim().toLowerCase() === 'true',
        },
        malformedSseMode: env.OPENAI_MALFORMED_SSE_MODE?.trim().toLowerCase() === 'skip' ? 'skip' : 'error',
    }
}

export function apply(ctx: Context, config: OpenAICompatibleConfig) {
    const provider = config.provider?.trim() || 'openai'
    const adapter = new OpenAICompatibleAdapter({
        ...config,
        getHeaders: () => {
            const dynamic = config.getHeaders?.()
            const traceparent = (ctx.get('telemetry') as { currentTraceparent?: () => string | undefined } | undefined)?.currentTraceparent?.()
            if (!traceparent && !dynamic) return undefined
            return {
                ...(traceparent ? { traceparent } : {}),
                ...(dynamic ?? {}),
            }
        },
    })
    ctx.effect(() => ctx.llm.registerAdapter(provider, adapter))
}
