// OpenTelemetry observability plugin: non-intrusively traces LLM and tool calls via Cordis waterfalls,
// using AsyncLocalStorage to maintain async call-chain context for a single unified trace_id across Go Runtime -> TS Harness -> Go MCP Gateway.

import { type Context, Service } from '@deepseek-ai/cordis'
import { context as otelContext, propagation, SpanStatusCode, trace, type Attributes, type Span, type Tracer } from '@opentelemetry/api'
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks'
import { W3CTraceContextPropagator } from '@opentelemetry/core'
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-http'
import { resourceFromAttributes } from '@opentelemetry/resources'
import { BasicTracerProvider, BatchSpanProcessor, SimpleSpanProcessor, type SpanExporter, type SpanProcessor } from '@opentelemetry/sdk-trace-base'
import type {} from '@kepler/llm'
import type {} from '@kepler/tools'

export interface Config {
    serviceName?: string
    // OTLP HTTP endpoint, e.g. http://127.0.0.1:4318 (when unset, spans are not exported over the network, while W3C traceparent propagation remains active)
    otlpEndpoint?: string
    // Unit tests can inject an InMemorySpanExporter directly
    spanExporter?: SpanExporter
}

export interface TelemetryService {
    withTraceparent<T>(traceparent: string | undefined, spanName: string, attributes: Attributes, fn: () => Promise<T>): Promise<T>
    currentTraceparent(): string | undefined
    forceFlush(): Promise<void>
}

declare module '@deepseek-ai/cordis' {
    interface Context {
        telemetry?: TelemetryService
    }
}

let contextManagerInstalled = false

function ensureGlobalContextManager() {
    if (contextManagerInstalled) return
    otelContext.setGlobalContextManager(new AsyncLocalStorageContextManager().enable())
    propagation.setGlobalPropagator(new W3CTraceContextPropagator())
    contextManagerInstalled = true
}

function normalizeOtlpUrl(raw: string): string {
    const trimmed = raw.replace(/\/+$/, '')
    return trimmed.endsWith('/v1/traces') ? trimmed : `${trimmed}/v1/traces`
}

export class TelemetryOtel extends Service implements TelemetryService {
    static inject = ['llm', 'tools']

    private provider: BasicTracerProvider
    private tracer: Tracer

    constructor(ctx: Context, config: Config = {}) {
        super(ctx, 'telemetry')
        ensureGlobalContextManager()

        const serviceName = config.serviceName ?? 'kepler-harness-worker'
        const spanProcessors: SpanProcessor[] = []

        if (config.spanExporter) {
            spanProcessors.push(new SimpleSpanProcessor(config.spanExporter))
        } else if (config.otlpEndpoint?.trim()) {
            const exporter = new OTLPTraceExporter({
                url: normalizeOtlpUrl(config.otlpEndpoint.trim()),
            })
            spanProcessors.push(new BatchSpanProcessor(exporter, {
                scheduledDelayMillis: 500,
            }))
        }

        this.provider = new BasicTracerProvider({
            resource: resourceFromAttributes({ 'service.name': serviceName }),
            spanProcessors,
        })
        this.tracer = this.provider.getTracer('kepler.harness')

        // 1. Wrap LLM streaming calls -> gen_ai.chat Span (following OpenTelemetry GenAI semantic conventions)
        ctx.on('llm/stream', (options, next) => {
            const parentCtx = otelContext.active()
            const span = this.tracer.startSpan('gen_ai.chat', {
                attributes: {
                    'gen_ai.operation.name': 'chat',
                    'gen_ai.provider.name': options.provider ?? 'default',
                    ...(options.model ? { 'gen_ai.request.model': options.model } : {}),
                    'kepler.messages_count': options.messages.length,
                },
            }, parentCtx)
            const spanCtx = trace.setSpan(parentCtx, span)
            const stream = otelContext.with(spanCtx, () => next())
            return traceAsyncIterable(stream, span, spanCtx)
        })

        // 2. Wrap tool executions -> gen_ai.execute_tool Span, preserving child context so tools-mcp can propagate traceparent
        ctx.on('tools/execute', async (exec, next) => {
            const parentCtx = otelContext.active()
            const span = this.tracer.startSpan('gen_ai.execute_tool', {
                attributes: {
                    'gen_ai.operation.name': 'execute_tool',
                    'gen_ai.tool.name': exec.name,
                    ...(exec.sessionId ? { 'kepler.session_id': exec.sessionId } : {}),
                    ...(exec.turnId ? { 'kepler.turn_id': exec.turnId } : {}),
                    ...(exec.toolCallId ? { 'kepler.tool_call_id': exec.toolCallId } : {}),
                },
            }, parentCtx)
            const spanCtx = trace.setSpan(parentCtx, span)
            try {
                const result = await otelContext.with(spanCtx, () => next())
                span.setAttribute('kepler.tool.is_error', Boolean(result.isError))
                if (result.isError) span.setStatus({ code: SpanStatusCode.ERROR, message: 'tool returned error' })
                return result
            } catch (error) {
                recordSpanError(span, error)
                throw error
            } finally {
                span.end()
            }
        })

        ctx.effect(() => async () => {
            await this.provider.shutdown().catch(() => {})
        })
    }

    // Restores parent context from the W3C traceparent dispatched by Go Runtime and runs the async task inside a child Span.
    async withTraceparent<T>(
        traceparent: string | undefined,
        spanName: string,
        attributes: Attributes,
        fn: () => Promise<T>,
    ): Promise<T> {
        const baseCtx = traceparent?.trim()
            ? propagation.extract(otelContext.active(), { traceparent: traceparent.trim() })
            : otelContext.active()
        const span = this.tracer.startSpan(spanName, { attributes }, baseCtx)
        const activeCtx = trace.setSpan(baseCtx, span)
        try {
            return await otelContext.with(activeCtx, fn)
        } catch (error) {
            recordSpanError(span, error)
            throw error
        } finally {
            span.end()
        }
    }

    // Exports the W3C traceparent of the currently active Span for tools-mcp / session-remote to propagate back to the Go control plane.
    currentTraceparent(): string | undefined {
        const carrier: Record<string, string> = {}
        propagation.inject(otelContext.active(), carrier)
        return carrier.traceparent || undefined
    }

    async forceFlush(): Promise<void> {
        await this.provider.forceFlush()
    }
}

async function* traceAsyncIterable<T extends { type: string }>(
    iterable: AsyncIterable<T>,
    span: Span,
    spanCtx: ReturnType<typeof otelContext.active>,
): AsyncIterable<T> {
    let textChunks = 0
    let toolCalls = 0
    try {
        const iterator = otelContext.with(spanCtx, () => iterable[Symbol.asyncIterator]())
        while (true) {
            const step = await otelContext.with(spanCtx, () => iterator.next())
            if (step.done) break
            if (step.value.type === 'text') textChunks++
            else if (step.value.type === 'tool-call') toolCalls++
            yield step.value
        }
        span.setAttributes({
            'kepler.llm.text_chunks': textChunks,
            'kepler.llm.tool_calls': toolCalls,
        })
    } catch (error) {
        recordSpanError(span, error)
        throw error
    } finally {
        span.end()
    }
}

function recordSpanError(span: Span, error: unknown) {
    const err = error instanceof Error ? error : new Error(String(error))
    span.recordException(err)
    span.setStatus({ code: SpanStatusCode.ERROR, message: err.message })
}

export default TelemetryOtel
