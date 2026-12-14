// Abstract LLM service. It does not connect to any model directly; it only defines message shapes and invocation contracts.

import {type Context, Service} from '@deepseek-ai/cordis'

declare module '@deepseek-ai/cordis' {
    interface Context {
        llm: LlmRuntime
    }

    interface Events {
        'llm/adapters-updated'(): void
        'llm/stream'(
            options: GenerateOptions & { provider?: string },
            next: () => AsyncIterable<StreamChunk>,
        ): AsyncIterable<StreamChunk>
    }
}

export interface ToolCall {
    id: string
    name: string
    // JSON string
    arguments: string
}

export type Message =
    | { role: 'system' | 'user'; content: string }
    | { role: 'assistant'; content: string; toolCalls?: ToolCall[] }
    | { role: 'tool'; content: string; toolCallId: string }

// Describes available tools to the model. parameters is a JSON Schema.
export interface ToolSchema {
    name: string
    description: string
    parameters: object
}

export type StreamChunk =
    | { type: 'text'; text: string }
    | { type: 'tool-call'; call: ToolCall }

export interface GenerateOptions {
    messages: Message[]
    tools?: ToolSchema[]
    model?: string
    signal?: AbortSignal
}

// Adapter: translates unified invocations into a specific model provider's API
export interface LlmAdapter {
    stream(options: GenerateOptions): AsyncIterable<StreamChunk>
}

export class LlmRuntime extends Service {
    private adapters = new Map<string, LlmAdapter>()

    constructor(ctx: Context) {
        super(ctx, 'llm')
    }

    // Adapter plugins call this to register themselves. Returns a dispose callback that unregisters automatically when the plugin unloads.
    registerAdapter(provider: string, adapter: LlmAdapter) {
        if (this.adapters.has(provider)) throw new Error(`llm provider "${provider}" already registered`)
        this.adapters.set(provider, adapter)
        this.ctx.emit('llm/adapters-updated')
        return () => {
            this.adapters.delete(provider)
            this.ctx.emit('llm/adapters-updated')
        }
    }

    providers() {
        return [...this.adapters.keys()]
    }

    // Streaming invocation wrapped in waterfall('llm/stream'):
    // Other plugins can add retries, logging, or request rewriting here without modifying this code.
    stream(options: GenerateOptions & { provider?: string }): AsyncIterable<StreamChunk> {
        const provider = options.provider ?? this.providers()[0]
        const adapter = provider && this.adapters.get(provider)
        if (!adapter) throw new Error('no llm adapter registered')
        return this.ctx.waterfall('llm/stream', options, () => adapter.stream(options))
    }
}

export default LlmRuntime
