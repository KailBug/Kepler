// Tool registry and execution pipeline: pre-execute (interception / approval suspension) -> execute -> post-execute.

import { type Context, Service } from '@deepseek-ai/cordis'
import type { ToolSchema } from '@kepler/llm'

export interface ToolExecution {
    name: string
    args: any
    sessionId?: string
    toolCallId?: string
    turnId?: string
    // True when resuming execution after human approval; policy plugins can allow execution based on this
    approved?: boolean
    // Cancellation signal propagated from AgentLoop / KeplerWorker so local and remote MCP tools can abort promptly
    signal?: AbortSignal
}

export interface ToolDefinition extends ToolSchema {
    // When true, suspends in pre-execute by default to wait for human approval
    requireApproval?: boolean
    execute(args: any, exec: ToolExecution): string | Promise<string>
}

export interface ToolResult {
    content: string
    isError?: boolean
    // True when pre-execute returns suspend, meaning execution has not happened yet and awaits human approval
    suspended?: boolean
    reason?: string
}

export type ToolDecision =
    | { allow: true; suspend?: false; reason?: string }
    | { allow: false; suspend?: false; reason?: string }
    | { allow?: false; suspend: true; reason?: string }

type Awaitable<T> = T | Promise<T>

declare module '@deepseek-ai/cordis' {
    interface Context {
        tools: ToolRuntime
    }

    interface Events {
        'tools/change'(): void
        'tools/pre-execute'(exec: ToolExecution, next: () => Awaitable<ToolDecision>): Awaitable<ToolDecision>
        'tools/execute'(exec: ToolExecution, next: () => Awaitable<ToolResult>): Awaitable<ToolResult>
        'tools/post-execute'(exec: ToolExecution, result: ToolResult, next: () => Awaitable<ToolResult>): Awaitable<ToolResult>
        'tools/result'(exec: ToolExecution, result: ToolResult): void
    }
}

export class ToolRuntime extends Service {
    private tools = new Map<string, ToolDefinition>()

    constructor(ctx: Context) {
        super(ctx, 'tools')
    }

    // The returned dispose callback can be passed to ctx.effect so it runs when the tool provider plugin unloads.
    register(tool: ToolDefinition) {
        const name = tool.name
        if (this.tools.has(name)) throw new Error(`tool "${name}" already registered`)
        this.tools.set(name, tool)
        this.ctx.emit('tools/change')

        let registered = true
        return () => {
            if (!registered) return
            registered = false
            this.tools.delete(name)
            this.ctx.emit('tools/change')
        }
    }

    list(): ToolSchema[] {
        return [...this.tools.values()].map(({ name, description, parameters }) => ({
            name, description, parameters,
        }))
    }

    async execute(exec: ToolExecution): Promise<ToolResult> {
        const tool = this.tools.get(exec.name)
        const decision = await this.ctx.waterfall('tools/pre-execute', exec, (): ToolDecision => {
            if (tool?.requireApproval && !exec.approved) {
                return { suspend: true, reason: `Tool ${exec.name} requires human approval` }
            }
            return { allow: true }
        })
        if (decision.suspend) {
            return { content: '', suspended: true, reason: decision.reason }
        }

        let result: ToolResult
        if (!decision.allow) {
            result = { content: `Blocked: ${decision.reason ?? 'invocation not allowed'} ${exec.name}`, isError: true }
        } else {
            result = await this.ctx.waterfall('tools/execute', exec, async () => {
                exec.signal?.throwIfAborted()
                if (!tool) return { content: `Unknown tool: ${exec.name}`, isError: true }
                try {
                    return { content: await tool.execute(exec.args, exec) }
                } catch (error) {
                    if (exec.signal?.aborted) throw error
                    if (error instanceof Error && (error as Error & { fatal?: boolean }).fatal) throw error
                    const message = error instanceof Error ? error.message : String(error)
                    return { content: `Tool error: ${message}`, isError: true }
                }
            })
        }

        result = await this.ctx.waterfall('tools/post-execute', exec, result, () => result)
        this.ctx.emit('tools/result', exec, result)
        return result
    }
}

export default ToolRuntime
