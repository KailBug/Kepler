import assert from 'node:assert/strict'
import { createServer } from 'node:http'
import { describe, it } from 'node:test'
import { Context } from '@deepseek-ai/cordis'
import * as agentSpine from '@kepler/agent-spine'
import LlmRuntime from '@kepler/llm'
import * as deepseek from '@kepler/llm-deepseek'
import * as openai from '@kepler/llm-openai'
import { create } from '@bufbuild/protobuf'
import { Code, ConnectError } from '@connectrpc/connect'
import { LeaseSchema, WorkerTaskSchema } from '@kepler/protocol/connect'
import RemoteSessionStore, { fromProtoEvent, toProtoEvent } from '@kepler/session-remote'
import SessionStore from '@kepler/session'
import { InMemorySpanExporter } from '@opentelemetry/sdk-trace-base'
import SystemPrompt from '@kepler/system-prompt'
import TelemetryOtel from '@kepler/telemetry-otel'
import ToolRuntime from '@kepler/tools'
import McpTools from '@kepler/tools-mcp'
import KeplerWorker from '@kepler/worker'

const persona = 'You are the Kepler assistant.'
const addSchema = {
    name: 'add',
    description: 'Compute the sum of two numbers',
    parameters: {
        type: 'object',
        properties: { a: { type: 'number' }, b: { type: 'number' } },
        required: ['a', 'b'],
    },
}
const addCall = { id: 'call-1', name: 'add', arguments: '{"a":2,"b":3}' }
const echo = {
    async *stream({ messages }) {
        const user = messages.findLast(message => message.role === 'user')
        yield { type: 'text', text: user.content }
    },
}

function createContext(t) {
    const app = new Context()
    t.after(() => app.fiber.dispose())
    return app
}

async function createAgent(t, config = {}) {
    const app = createContext(t)
    await app.plugin(agentSpine, { persona, agent: config })
    return app
}

describe('SystemPrompt', () => {
    it('builds the configured persona', async t => {
        const app = createContext(t)
        await app.plugin(SystemPrompt, { persona })
        assert.equal(app.systemPrompt.build(), persona)
    })
})

describe('LLM', () => {
    it('registers, streams from, and unregisters adapters', async t => {
        const app = createContext(t)
        await app.plugin(LlmRuntime)
        assert.deepEqual(app.llm.providers(), [])
        const unregister = app.llm.registerAdapter('echo', echo)
        assert.deepEqual(app.llm.providers(), ['echo'])
        const messages = [{ role: 'user', content: 'Hello, Kepler' }]
        const chunks = []
        for await (const chunk of app.llm.stream({ provider: 'echo', messages })) {
            chunks.push(chunk)
        }
        assert.deepEqual(chunks, [{ type: 'text', text: 'Hello, Kepler' }])
        unregister()
        assert.deepEqual(app.llm.providers(), [])
    })
})

describe('Session', () => {
    it('looks up sessions, derives messages, increments seq, and broadcasts events', async t => {
        const app = createContext(t)
        await app.plugin(SessionStore)
        const observed = []
        app.on('session/created', session => observed.push(`created:${session.id}`))
        app.on('session/event', (session, entry) => observed.push(`${session.id}:${entry.seq}:${entry.type}`))

        const session = app.sessions.create('demo')
        assert.equal(app.sessions.get('demo')?.id, 'demo')
        const e1 = await session.append({ type: 'user', text: 'What is 2 + 3?' }, 'turn-1')
        const e2 = await session.append({ type: 'assistant', text: '', toolCalls: [addCall] }, 'turn-1')
        const e3 = await session.append({ type: 'tool-result', toolCallId: addCall.id, name: addCall.name, content: '5' }, 'turn-1')

        assert.deepEqual([e1.seq, e2.seq, e3.seq], [1, 2, 3])
        assert.equal(e1.turnId, 'turn-1')
        assert.equal(e2.sessionId, 'demo')
        assert.ok(e1.id && e2.id && e1.id !== e2.id)
        assert.deepEqual(session.eventsSince(1).map(e => e.seq), [2, 3])
        assert.deepEqual(session.deriveMessages(), [
            { role: 'user', content: 'What is 2 + 3?' },
            { role: 'assistant', content: '', toolCalls: [addCall] },
            { role: 'tool', content: '5', toolCallId: addCall.id },
        ])
        assert.deepEqual(observed, ['created:demo', 'demo:1:user', 'demo:2:assistant', 'demo:3:tool-result'])
    })

    it('restores a session from an existing event log and validates monotonic seq', async t => {
        const app = createContext(t)
        await app.plugin(SessionStore)
        const original = app.sessions.create('s-1')
        await original.append({ type: 'user', text: 'hi' }, 't-1')
        await original.append({ type: 'assistant', text: 'hello' }, 't-1')

        const restored = app.sessions.restore('s-1', original.log)
        assert.equal(restored.lastSeq, 2)
        const e3 = await restored.append({ type: 'user', text: 'next' }, 't-2')
        assert.equal(e3.seq, 3)
        assert.equal(restored.deriveMessages().length, 3)
        assert.throws(() => app.sessions.restore('s-1', [e3, original.log[0]]), /invalid session event seq/)
        assert.throws(() => app.sessions.restore('other', [original.log[0]]), /does not match/)
    })

    it('Write-Ahead: persistence failure does not mutate in-memory log or broadcast events', async t => {
        const app = createContext(t)
        await app.plugin(SessionStore)
        const session = app.sessions.create('wa')
        let emitted = 0
        app.on('session/event', () => emitted++)
        app.on('session/persist', () => { throw new Error('disk full') })

        await assert.rejects(session.append({ type: 'user', text: 'hello' }, 't-1'), /disk full/)
        assert.equal(session.log.length, 0)
        assert.equal(session.lastSeq, 0)
        assert.equal(emitted, 0)
    })
})

describe('Tools', () => {
    it('registers, executes, intercepts, and unregisters tools', async t => {
        const app = createContext(t)
        await app.plugin(ToolRuntime)
        let calls = 0
        const tool = {
            ...addSchema,
            async execute({ a, b }) {
                calls++
                return String(a + b)
            },
        }
        const unregister = app.tools.register(tool)
        assert.deepEqual(app.tools.list(), [addSchema])
        assert.throws(() => app.tools.register(tool), /already registered/)
        const request = { name: 'add', args: { a: 2, b: 3 } }
        assert.deepEqual(await app.tools.execute(request), { content: '5' })

        app.on('tools/pre-execute', (exec, next) => {
            if (exec.sessionId === 'read-only') return { allow: false, reason: 'read-only session' }
            return next()
        })
        assert.deepEqual(await app.tools.execute({ ...request, sessionId: 'read-only' }), {
            content: 'Blocked: read-only session add', isError: true,
        })
        assert.equal(calls, 1)
        unregister()
        assert.deepEqual(app.tools.list(), [])
        assert.deepEqual(await app.tools.execute(request), { content: 'Unknown tool: add', isError: true })
    })
})

describe('AgentSpine', () => {
    it('assembles core services and can be re-mounted after dispose', async t => {
        const app = createContext(t)
        const spine = await app.plugin(agentSpine, { persona, agent: { maxSteps: 3 } })
        assert.equal(app.systemPrompt.build(), persona)
        assert.equal(app.agentLoop.config.maxSteps, 3)
        assert.deepEqual(app.llm.providers(), [])
        assert.deepEqual(app.tools.list(), [])
        app.sessions.create('first')

        await spine.dispose()
        for (const service of ['llm', 'sessions', 'tools', 'systemPrompt', 'agentLoop']) {
            assert.equal(app.get(service), undefined, service)
        }
        await app.plugin(agentSpine)
        assert.equal(app.sessions.get('first'), undefined)
        assert.equal(app.agentLoop.config.maxSteps, 8)
    })
})

describe('AgentLoop', () => {
    it('returns answers without tools and preserves multi-turn history', async t => {
        const app = await createAgent(t)
        app.llm.registerAdapter('echo', echo)
        const session = app.sessions.create()
        for (const input of ['First question', 'Second question']) {
            assert.equal(await app.agentLoop.run(session, input), input)
        }
        assert.deepEqual(session.deriveMessages().map(({ role, content }) => [role, content]), [
            ['user', 'First question'], ['assistant', 'First question'], ['user', 'Second question'], ['assistant', 'Second question'],
        ])
    })

    it('executes tools, feeds back results, and streams final answer', async t => {
        const app = await createAgent(t, { provider: 'scripted', model: 'local' })
        const session = app.sessions.create()
        const { signal } = new AbortController()
        const events = []
        app.on('agent/status', (_, status) => events.push(status))
        app.on('agent/request', (_, step) => events.push(step))
        app.on('agent/tool-call', (_, call) => events.push(call.id))
        app.on('agent/text-delta', (_, text) => events.push(text))
        app.tools.register({ ...addSchema, execute: ({ a, b }) => String(a + b) })
        app.llm.registerAdapter('scripted', {
            async *stream(options) {
                const { messages } = options
                assert.deepEqual(messages[0], { role: 'system', content: persona })
                assert.deepEqual(options.tools, [addSchema])
                assert.equal(options.model, 'local')
                assert.equal(options.signal, signal)
                if (messages.at(-1).role === 'user') {
                    yield { type: 'tool-call', call: addCall }
                    return
                }
                assert.deepEqual(messages.at(-2).toolCalls, [addCall])
                const result = messages.at(-1)
                assert.deepEqual(result, { role: 'tool', content: '5', toolCallId: addCall.id })
                yield { type: 'text', text: 'Result is ' }
                yield { type: 'text', text: result.content }
            },
        })

        assert.equal(await app.agentLoop.run(session, 'What is 2 + 3?', signal), 'Result is 5')
        assert.deepEqual(session.log.map(entry => entry.type), ['user', 'assistant', 'tool-result', 'assistant', 'turn-ended'])
        assert.deepEqual(events, ['busy', 1, 'call-1', 2, 'Result is ', '5', 'idle'])
    })

    it('stops at maxSteps when tools are repeatedly requested', async t => {
        const app = await createAgent(t, { maxSteps: 2 })
        app.tools.register({ ...addSchema, execute: ({ a, b }) => String(a + b) })
        app.llm.registerAdapter('repeat', {
            async *stream() { yield { type: 'tool-call', call: addCall } },
        })
        const steps = []
        app.on('agent/request', (_, step) => steps.push(step))
        const reply = await app.agentLoop.run(app.sessions.create(), 'keep computing')
        assert.equal(reply, '(Stopped after reaching max steps)')
        assert.deepEqual(steps, [1, 2])
    })

    it('propagates adapter errors and returns to idle', async t => {
        const app = await createAgent(t)
        const statuses = []
        app.on('agent/status', (_, status) => statuses.push(status))
        await assert.rejects(app.agentLoop.run(app.sessions.create(), 'hello'), /no llm adapter registered/)
        assert.deepEqual(statuses, ['busy', 'idle'])
    })

    it('Write-Ahead: does not execute side-effecting tools when persisting assistant fails', async t => {
        const app = await createAgent(t)
        let executed = 0
        app.tools.register({ ...addSchema, execute: ({ a, b }) => { executed++; return String(a + b) } })
        app.llm.registerAdapter('tool-once', {
            async *stream() { yield { type: 'tool-call', call: addCall } },
        })
        app.on('session/persist', (_session, event, next) => {
            if (event.type === 'assistant') throw new Error('stale epoch')
            return next()
        })
        const session = app.sessions.create()
        await assert.rejects(app.agentLoop.submit(session, '2 + 3'), /stale epoch/)
        assert.equal(executed, 0)
    })

    it('checkpoint recovery: resumes from persisted assistant(toolCalls) without re-invoking the initial LLM call', async t => {
        const app = await createAgent(t)
        let toolRuns = 0
        let llmRuns = 0
        app.tools.register({ ...addSchema, execute: ({ a, b }) => { toolRuns++; return String(a + b) } })
        app.llm.registerAdapter('after-tool', {
            async *stream({ messages }) {
                llmRuns++
                assert.equal(messages.at(-1).role, 'tool')
                yield { type: 'text', text: `Answer is ${messages.at(-1).content}` }
            },
        })
        // Simulate a Worker crashing after persisting assistant(toolCalls), and a new process taking over via restore + resume
        const restored = app.sessions.restore('crash-1', [
            { id: 'e1', seq: 1, sessionId: 'crash-1', turnId: 't1', ts: 1, type: 'user', text: '2 + 3' },
            { id: 'e2', seq: 2, sessionId: 'crash-1', turnId: 't1', ts: 2, type: 'assistant', text: '', toolCalls: [addCall] },
        ])
        const result = await app.agentLoop.resume(restored)
        assert.equal(result.status, 'completed')
        assert.equal(result.text, 'Answer is 5')
        assert.equal(toolRuns, 1)
        assert.equal(llmRuns, 1)
    })

    it('HITL approval: suspends, resumes after approval, and returns error result on denial', async t => {
        const app = await createAgent(t)
        let toolRuns = 0
        app.tools.register({
            ...addSchema,
            requireApproval: true,
            execute: ({ a, b }) => { toolRuns++; return String(a + b) },
        })
        app.llm.registerAdapter('scripted', {
            async *stream({ messages }) {
                const last = messages.at(-1)
                if (last.role === 'user') return yield { type: 'tool-call', call: addCall }
                yield { type: 'text', text: `Received tool feedback: ${last.content}` }
            },
        })

        // Branch 1: approved
        const s1 = app.sessions.create('approve')
        const suspended = await app.agentLoop.submit(s1, 'calculate')
        assert.equal(suspended.status, 'suspended')
        assert.equal(toolRuns, 0)
        assert.equal(s1.pendingApprovals().length, 1)

        await s1.append({ type: 'approval-resolved', toolCallId: addCall.id, approved: true }, suspended.turnId)
        const resumed = await app.agentLoop.resume(s1)
        assert.equal(resumed.status, 'completed')
        assert.equal(resumed.text, 'Received tool feedback: 5')
        assert.equal(toolRuns, 1)

        // Branch 2: denied
        const s2 = app.sessions.create('deny')
        const suspended2 = await app.agentLoop.submit(s2, 'calculate again')
        assert.equal(suspended2.status, 'suspended')
        await s2.append({ type: 'approval-resolved', toolCallId: addCall.id, approved: false, reason: 'high risk' }, suspended2.turnId)
        const denied = await app.agentLoop.resume(s2)
        assert.equal(denied.status, 'completed')
        assert.match(denied.text, /Approval denied: high risk/)
        assert.equal(toolRuns, 1)
    })
})

describe('DeepSeek', () => {
    // Split by bytes to cover SSE cross-chunk framing and multi-byte UTF-8 characters split across chunk boundaries.
    function deepSeekStream(deltas) {
        const lines = deltas.map(delta => 'data: ' + JSON.stringify({ choices: [{ delta }] }))
        const bytes = new TextEncoder().encode([': keep-alive', ...lines, 'data: [DONE]'].join('\r\n\r\n'))
        return new Response(new ReadableStream({
            start(controller) {
                for (let i = 0; i < bytes.length; i += 5) controller.enqueue(bytes.subarray(i, i + 5))
                controller.close()
            },
        }))
    }

    it('reassembles fragmented tool calls via AgentLoop, returns tool result, and saves final answer', async t => {
        const app = await createAgent(t, { provider: 'deepseek', model: 'request-model' })
        const plugin = await app.plugin(deepseek, { apiKey: 'test-key', baseURL: 'https://example.invalid/v1/' })
        app.tools.register({ ...addSchema, execute: ({ a, b }) => String(a + b) })
        const session = app.sessions.create()
        const { signal } = new AbortController()
        const chunks = []
        app.on('agent/text-delta', (_, text) => chunks.push(text))

        const fetchMock = t.mock.method(globalThis, 'fetch', async (url, init) => {
            assert.equal(url, 'https://example.invalid/v1/chat/completions')
            assert.equal(init.method, 'POST')
            assert.equal(init.headers.Authorization, 'Bearer test-key')
            assert.equal(init.signal, signal)
            const body = JSON.parse(init.body)
            assert.equal(body.stream, true)
            assert.equal(body.model, 'request-model')
            assert.deepEqual(body.tools, [{ type: 'function', function: addSchema }])
            assert.deepEqual(body.thinking, { type: 'disabled' })
            assert.deepEqual(body.messages.slice(0, 2), [
                { role: 'system', content: persona },
                { role: 'user', content: 'Compute 2 + 3' },
            ])
            if (body.messages.length === 2) {
                return deepSeekStream([
                    { tool_calls: [{ index: 0, id: 'call-1', function: { name: 'a', arguments: '{"a":2' } }] },
                    { tool_calls: [{ index: 0, function: { name: 'dd', arguments: ',"b":3}' } }] },
                ])
            }
            assert.deepEqual(body.messages.slice(2), [
                { role: 'assistant', content: '', tool_calls: [
                    { id: 'call-1', type: 'function', function: { name: 'add', arguments: addCall.arguments } },
                ] },
                { role: 'tool', content: '5', tool_call_id: 'call-1' },
            ])
            return deepSeekStream([{ content: 'Result → ' }, { content: '5' }])
        })

        assert.equal(await app.agentLoop.run(session, 'Compute 2 + 3', signal), 'Result → 5')
        assert.deepEqual(chunks, ['Result → ', '5'])
        assert.equal(session.deriveMessages().at(-1).content, 'Result → 5')
        assert.equal(fetchMock.mock.callCount(), 2)
        await plugin.dispose()
        assert.deepEqual(app.llm.providers(), [])
    })

    it('handles requests without tools, HTTP errors, and stream interruptions', async t => {
        const app = await createAgent(t)
        await app.plugin(deepseek, { apiKey: 'test-key' })
        const session = app.sessions.create()
        const fetchMock = t.mock.method(globalThis, 'fetch', async (url, init) => {
            assert.equal(url, 'https://api.deepseek.com/chat/completions')
            const body = JSON.parse(init.body)
            assert.equal(body.model, 'deepseek-flash')
            assert.equal(body.tools, undefined)
            return new Response('rate limited', { status: 429 })
        })
        await assert.rejects(app.agentLoop.run(session, 'hello'), /DeepSeek API 429/)
        fetchMock.mock.mockImplementation(async () => new Response('data: {"choices":[]}\n\n'))
        await assert.rejects(app.agentLoop.run(session, 'retry'), /ended before \[DONE\]/)
        assert.deepEqual(session.log.map(entry => entry.type), ['user', 'turn-ended', 'user', 'turn-ended'])
        assert.ok(session.log.filter(e => e.type === 'turn-ended').every(e => e.status === 'failed'))
    })

    it('Live API streaming chat', { skip: process.env.npm_lifecycle_event !== 'test:deepseek' && process.env.KEPLER_TEST_DEEPSEEK !== '1' }, async t => {
        assert.ok(process.env.DEEPSEEK_API_KEY, 'Please set DEEPSEEK_API_KEY in the project root .env file')
        const app = await createAgent(t, { provider: 'deepseek' })
        await app.plugin(deepseek, { apiKey: process.env.DEEPSEEK_API_KEY })
        const session = app.sessions.create()
        const chunks = []
        app.on('agent/text-delta', (_, text) => {
            chunks.push(text)
            process.stdout.write(text)
        })
        const reply = await app.agentLoop.run(session, 'Please reply only with: Hello, Kepler.', AbortSignal.timeout(90000))
        process.stdout.write('\n')
        assert.ok(reply.trim())
        assert.equal(chunks.join(''), reply)
        assert.equal(session.deriveMessages().at(-1).content, reply)
    })
})

describe('OpenAICompatible', () => {
    function sseResponse(lines) {
        const bytes = new TextEncoder().encode([...lines, 'data: [DONE]'].join('\n\n') + '\n\n')
        return new Response(new ReadableStream({
            start(controller) {
                controller.enqueue(bytes)
                controller.close()
            },
        }), { headers: { 'Content-Type': 'text/event-stream; charset=utf-8' } })
    }

    it('supports generic capability flags, optional apiKey, non-streaming JSON, env config, and DeepSeek preset subclass', async t => {
        const dsAdapter = new deepseek.DeepSeekAdapter({ apiKey: 'ds-key' })
        assert.ok(dsAdapter instanceof openai.OpenAICompatibleAdapter)
        assert.equal(dsAdapter.config.capabilities.disableThinkingOnTools, true)

        assert.deepEqual(
            openai.openAIConfigFromEnv({ KEPLER_MOCKLLM_URL: 'http://127.0.0.1:8089/v1', KEPLER_MOCKLLM_SCENARIO: 'two-step-tools' }),
            {
                provider: 'mock',
                label: 'MockLLM',
                baseURL: 'http://127.0.0.1:8089/v1',
                apiKey: undefined,
                model: 'mock-two-step-tools',
                headers: { 'X-Mock-Scenario': 'two-step-tools' },
                capabilities: {
                    streaming: true,
                    toolCalling: true,
                    disableThinkingOnTools: false,
                    includeUsage: false,
                    validateToolArguments: true,
                },
                retry: {
                    maxRetries: undefined,
                    baseDelayMs: undefined,
                    maxDelayMs: undefined,
                    retryOnProtocolError: false,
                },
                malformedSseMode: 'error',
            },
        )
        assert.equal(openai.openAIConfigFromEnv({ LLM_PROVIDER: 'deepseek', OPENAI_BASE_URL: 'http://ignored' }), null)

        const app = await createAgent(t, { provider: 'local-openai' })
        await app.plugin(openai, {
            provider: 'local-openai',
            baseURL: 'http://127.0.0.1:11434/v1/',
            model: 'qwen-local',
            headers: { 'X-Custom-Tenant': 'demo' },
            capabilities: { streaming: false, toolCalling: false },
        })
        app.tools.register({ ...addSchema, execute: ({ a, b }) => String(a + b) })
        const session = app.sessions.create()

        const fetchMock = t.mock.method(globalThis, 'fetch', async (url, init) => {
            assert.equal(url, 'http://127.0.0.1:11434/v1/chat/completions')
            assert.equal(init.headers.Authorization, undefined)
            assert.equal(init.headers['X-Custom-Tenant'], 'demo')
            const body = JSON.parse(init.body)
            assert.equal(body.stream, false)
            assert.equal(body.model, 'qwen-local')
            assert.equal(body.tools, undefined)
            assert.equal(body.thinking, undefined)
            return new Response(JSON.stringify({
                id: 'chatcmpl-local',
                object: 'chat.completion',
                choices: [{
                    index: 0,
                    message: { role: 'assistant', content: 'non-streaming direct result' },
                    finish_reason: 'stop',
                }],
            }), { headers: { 'Content-Type': 'application/json' } })
        })

        assert.equal(await app.agentLoop.run(session, 'hello'), 'non-streaming direct result')
        assert.equal(fetchMock.mock.callCount(), 1)
    })

    it('retries 429/5xx using Retry-After and exponential backoff, aborting promptly on AbortSignal', async t => {
        assert.equal(openai.parseRetryAfterMs('0'), 0)
        assert.equal(openai.parseRetryAfterMs('1.5'), 1500)
        const futureDate = new Date(Date.now() + 2000).toUTCString()
        const dateDelta = openai.parseRetryAfterMs(futureDate, Date.now())
        assert.ok(dateDelta !== null && dateDelta >= 500 && dateDelta <= 3000)
        assert.equal(openai.parseRetryAfterMs('not-a-date'), null)

        const app = await createAgent(t, { provider: 'openai' })
        await app.plugin(openai, {
            baseURL: 'https://mock.invalid/v1',
            model: 'gpt-test',
            retry: { maxRetries: 2, baseDelayMs: 20, maxDelayMs: 5000, jitterRatio: 0 },
        })
        const session = app.sessions.create()

        let attempts = 0
        const fetchMock = t.mock.method(globalThis, 'fetch', async () => {
            attempts++
            if (attempts === 1) {
                return new Response('too many requests', { status: 429, headers: { 'Retry-After': '0.02' } })
            }
            if (attempts === 2) {
                return new Response('temporary outage', { status: 503 })
            }
            return sseResponse(['data: {"choices":[{"delta":{"content":"retry succeeded"}}]}'])
        })

        assert.equal(await app.agentLoop.run(session, 'trigger backoff retry'), 'retry succeeded')
        assert.equal(attempts, 3)

        // External cancellation during backoff should abort immediately without waiting 5s for Retry-After
        fetchMock.mock.mockImplementation(async () => new Response('slow retry', {
            status: 429,
            headers: { 'Retry-After': '5' },
        }))
        const abort = new AbortController()
        setTimeout(() => abort.abort(new Error('user cancelled during backoff')), 40)
        const start = Date.now()
        const cancelled = await app.agentLoop.submit(session, 'cancel during backoff', abort.signal)
        assert.equal(cancelled.status, 'cancelled')
        assert.ok(Date.now() - start < 1000, 'abort during Retry-After backoff should return quickly')
    })

    it('handles malformed SSE JSON, skip tolerance mode, truncated tool arg interception, and protocol error retries', async t => {
        // 1. Default error mode: fails gracefully on corrupted JSON without crashing
        const app1 = await createAgent(t, { provider: 'openai' })
        await app1.plugin(openai, {
            baseURL: 'https://mock.invalid/v1',
            model: 'gpt-test',
            retry: { maxRetries: 0 },
        })
        const s1 = app1.sessions.create()
        let toolRuns = 0
        app1.tools.register({
            ...addSchema,
            execute: ({ a, b }) => {
                toolRuns++
                return String(a + b)
            },
        })

        const fetchMock = t.mock.method(globalThis, 'fetch', async () => new Response(
            'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\ndata: {"choices":[{"delta":{"content":"corrupt\n\n',
            { headers: { 'Content-Type': 'text/event-stream' } },
        ))
        await assert.rejects(
            app1.agentLoop.run(s1, 'bad JSON'),
            err => err instanceof openai.LlmProtocolError && err.code === 'malformed_json',
        )
        assert.equal(s1.log.at(-1).type, 'turn-ended')
        assert.equal(s1.log.at(-1).status, 'failed')

        // 2. Truncated tool_calls arguments: must intercept and refuse to run side-effecting tools
        fetchMock.mock.mockImplementation(async () => sseResponse([
            'data: {"choices":[{"delta":{"content":"preparing tool call"}}]}',
            'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call-trunc","function":{"name":"add","arguments":"{\\"a\\":2,\\"b\\":"}}]}}]}',
        ]))
        await assert.rejects(
            app1.agentLoop.run(s1, 'truncated args'),
            err => err instanceof openai.LlmProtocolError && err.code === 'malformed_tool_args',
        )
        assert.equal(toolRuns, 0, 'corrupted tool_calls arguments must never execute the tool')

        // 3. Skip mode: discards a single corrupted frame and finishes the valid stream
        const app2 = await createAgent(t, { provider: 'openai' })
        await app2.plugin(openai, {
            baseURL: 'https://mock.invalid/v1',
            model: 'gpt-test',
            malformedSseMode: 'skip',
            retry: { maxRetries: 0 },
        })
        fetchMock.mock.mockImplementation(async () => sseResponse([
            'data: {"choices":[{"delta":{"content":"first-half"}}]}',
            'data: {corrupt-json-frame',
            'data: {"choices":[{"delta":{"content":"-second-half"}}]}',
        ]))
        assert.equal(await app2.agentLoop.run(app2.sessions.create(), 'skip bad frame'), 'first-half-second-half')

        // 4. retryOnProtocolError=true: transparently retries on a corrupted frame before any chunk is emitted
        const app3 = await createAgent(t, { provider: 'openai' })
        await app3.plugin(openai, {
            baseURL: 'https://mock.invalid/v1',
            model: 'gpt-test',
            retry: { maxRetries: 1, baseDelayMs: 10, retryOnProtocolError: true, jitterRatio: 0 },
        })
        let protoAttempts = 0
        fetchMock.mock.mockImplementation(async () => {
            protoAttempts++
            if (protoAttempts === 1) {
                return new Response('data: {"choices":[{"delta":{"role":"assistant"}}]}\n\ndata: {broken\n\n')
            }
            return sseResponse(['data: {"choices":[{"delta":{"content":"recovered after bad frame"}}]}'])
        })
        assert.equal(await app3.agentLoop.run(app3.sessions.create(), 'retry bad frame'), 'recovered after bad frame')
        assert.equal(protoAttempts, 2)
    })

    it('automatically propagates active Span context via HTTP traceparent when TelemetryOtel is mounted', async t => {
        const app = await createAgent(t, { provider: 'openai' })
        const exporter = new InMemorySpanExporter()
        await app.plugin(TelemetryOtel, { serviceName: 'openai-trace-test', spanExporter: exporter })
        await app.plugin(openai, { baseURL: 'https://mock.invalid/v1', model: 'gpt-trace' })

        const parentTraceId = '4bf92f3577b34da6a3ce929d0e0e4736'
        const incomingTraceparent = `00-${parentTraceId}-00f067aa0ba902b7-01`
        let sentTraceparent = ''

        t.mock.method(globalThis, 'fetch', async (_url, init) => {
            sentTraceparent = init.headers.traceparent ?? ''
            return sseResponse(['data: {"choices":[{"delta":{"content":"traced"}}]}'])
        })

        const reply = await app.telemetry.withTraceparent(incomingTraceparent, 'test.root', {}, () =>
            app.agentLoop.run(app.sessions.create(), 'trace'),
        )
        assert.equal(reply, 'traced')
        assert.match(sentTraceparent, new RegExp(`^00-${parentTraceId}-[0-9a-f]{16}-01$`))
    })
})

describe('KeplerWorker', () => {
    it('losslessly converts SessionEvent to and from Protobuf', () => {
        const samples = [
            { id: 'e1', seq: 1, sessionId: 's1', turnId: 't1', ts: 100, type: 'user', text: 'hi' },
            { id: 'e2', seq: 2, sessionId: 's1', turnId: 't1', ts: 101, type: 'assistant', text: '', toolCalls: [addCall] },
            { id: 'e3', seq: 3, sessionId: 's1', turnId: 't1', ts: 102, type: 'approval-requested', toolCallId: 'call-1', name: 'add', arguments: '{"a":2,"b":3}', reason: 'approval required' },
            { id: 'e4', seq: 4, sessionId: 's1', turnId: 't1', ts: 103, type: 'approval-resolved', toolCallId: 'call-1', approved: true, reason: 'ok' },
            { id: 'e5', seq: 5, sessionId: 's1', turnId: 't1', ts: 104, type: 'tool-result', toolCallId: 'call-1', name: 'add', content: '5' },
            { id: 'e6', seq: 6, sessionId: 's1', turnId: 't1', ts: 105, type: 'turn-ended', status: 'completed' },
        ]
        for (const ev of samples) {
            const roundTrip = fromProtoEvent(toProtoEvent(ev))
            assert.deepEqual(roundTrip, ev)
        }
    })

    it('acquires tasks, performs Write-Ahead remote persistence, handles approval suspension and stale epoch exit', async t => {
        const app = await createAgent(t)
        let toolRuns = 0
        app.tools.register({
            ...addSchema,
            execute: ({ a, b }) => { toolRuns++; return String(a + b) },
        })
        app.llm.registerAdapter('scripted', {
            async *stream({ messages }) {
                const last = messages.at(-1)
                if (last.role === 'user') return yield { type: 'tool-call', call: addCall }
                yield { type: 'text', text: `answer=${last.content}` }
            },
        })

        let seq = 1
        const appended = []
        const completed = []
        const failed = []
        let rejectAppend = false

        const mockClient = {
            async acquireTask() {
                return {
                    task: create(WorkerTaskSchema, {
                        taskId: 'task-1',
                        sessionId: 'sess-remote-1',
                        turnId: 'turn-1',
                        agentId: 'default',
                        lease: create(LeaseSchema, { leaseId: 'lease-1', epoch: 1n, expiresAtMs: BigInt(Date.now() + 30_000) }),
                        events: [toProtoEvent({ id: 'u1', seq: 1, sessionId: 'sess-remote-1', turnId: 'turn-1', ts: 1, type: 'user', text: '2+3' })],
                    }),
                }
            },
            async appendEvents(req) {
                if (rejectAppend) throw new ConnectError('stale lease epoch', Code.FailedPrecondition)
                assert.equal(req.leaseId, 'lease-1')
                assert.equal(req.epoch, 1n)
                for (const pb of req.events) {
                    seq++
                    appended.push(fromProtoEvent(pb))
                }
                return { lastSeq: BigInt(seq) }
            },
            async renewLease() { return {} },
            async completeTask(req) { completed.push(req); return {} },
            async suspendTask() { return {} },
            async failTask(req) { failed.push(req); return {} },
        }

        await app.plugin(RemoteSessionStore, { client: mockClient, strict: true })
        await app.plugin(KeplerWorker, { workerId: 'w-test', autoStart: false })

        // 1. Normal completion: Write-Ahead remote persistence of 4 events and completeTask
        assert.equal(await app.worker.runOnce(), true)
        assert.deepEqual(appended.map(e => e.type), ['assistant', 'tool-result', 'assistant', 'turn-ended'])
        assert.equal(toolRuns, 1)
        assert.equal(completed.length, 1)
        assert.equal(failed.length, 0)

        // 2. Stale epoch: appendEvents throws FailedPrecondition -> does not run tool and does not call failTask
        rejectAppend = true
        seq = 1
        assert.equal(await app.worker.runOnce(), true)
        assert.equal(toolRuns, 1)
        assert.equal(failed.length, 0)
    })

    it('triggers AbortController to abort tools and model streams on RenewLease.cancelRequested or Heartbeat.cancelTaskIds', async t => {
        const app = await createAgent(t)
        let toolAborted = false
        let toolStartedResolve
        const toolStarted = new Promise(resolve => { toolStartedResolve = resolve })

        app.tools.register({
            name: 'slow_op',
            description: 'Simulates a long-running tool',
            parameters: { type: 'object', properties: {} },
            execute: (_args, exec) => new Promise((resolve, reject) => {
                toolStartedResolve()
                const timer = setTimeout(() => resolve('should-not-finish'), 10_000)
                exec.signal?.addEventListener('abort', () => {
                    clearTimeout(timer)
                    toolAborted = true
                    reject(exec.signal.reason ?? new Error('aborted'))
                }, { once: true })
            }),
        })
        app.llm.registerAdapter('slow-tool-llm', {
            async *stream({ messages }) {
                if (messages.at(-1).role === 'user') {
                    return yield { type: 'tool-call', call: { id: 'call-slow-1', name: 'slow_op', arguments: '{}' } }
                }
                yield { type: 'text', text: 'never' }
            },
        })

        let seq = 1
        let cancelFlag = false
        const completed = []
        const failed = []

        const mockClient = {
            async acquireTask() {
                return {
                    task: create(WorkerTaskSchema, {
                        taskId: 'task-cancel-1',
                        sessionId: 'sess-cancel-1',
                        turnId: 'turn-cancel-1',
                        agentId: 'default',
                        lease: create(LeaseSchema, { leaseId: 'lease-c1', epoch: 1n, expiresAtMs: BigInt(Date.now() + 30_000) }),
                        events: [toProtoEvent({ id: 'u1', seq: 1, sessionId: 'sess-cancel-1', turnId: 'turn-cancel-1', ts: 1, type: 'user', text: 'run slow' })],
                    }),
                }
            },
            async appendEvents(req) {
                if (cancelFlag) throw new ConnectError('task is cancelled', Code.Canceled)
                seq += req.events.length
                return { lastSeq: BigInt(seq) }
            },
            async renewLease() {
                return { cancelRequested: cancelFlag }
            },
            async heartbeat() {
                return { cancelTaskIds: cancelFlag ? ['task-cancel-1'] : [] }
            },
            async completeTask(req) { completed.push(req); return {} },
            async suspendTask() { return {} },
            async failTask(req) { failed.push(req); return {} },
        }

        await app.plugin(RemoteSessionStore, { client: mockClient, strict: true })
        await app.plugin(KeplerWorker, { workerId: 'w-cancel', renewIntervalMs: 50, autoStart: false })

        const startAt = Date.now()
        const runPromise = app.worker.runOnce()
        await toolStarted
        cancelFlag = true
        await runPromise
        const elapsedMs = Date.now() - startAt

        assert.equal(toolAborted, true)
        assert.ok(elapsedMs < 2000, `expected abort within 2s, took ${elapsedMs}ms`)
        assert.equal(completed.length, 0)
        assert.equal(failed.length, 0)

        // Verify Heartbeat.cancelTaskIds can also independently trigger abort (large renewIntervalMs, relying solely on sendHeartbeat)
        toolAborted = false
        cancelFlag = false
        let hbToolResolve
        const hbToolStarted = new Promise(resolve => { hbToolResolve = resolve })
        toolStartedResolve = hbToolResolve

        const app2 = await createAgent(t)
        app2.tools.register({
            name: 'slow_op',
            description: 'Simulates a long-running tool',
            parameters: { type: 'object', properties: {} },
            execute: (_args, exec) => new Promise((resolve, reject) => {
                toolStartedResolve()
                const timer = setTimeout(() => resolve('should-not-finish'), 10_000)
                exec.signal?.addEventListener('abort', () => {
                    clearTimeout(timer)
                    toolAborted = true
                    reject(exec.signal.reason ?? new Error('aborted'))
                }, { once: true })
            }),
        })
        app2.llm.registerAdapter('slow-tool-llm', {
            async *stream({ messages }) {
                if (messages.at(-1).role === 'user') {
                    return yield { type: 'tool-call', call: { id: 'call-slow-2', name: 'slow_op', arguments: '{}' } }
                }
                yield { type: 'text', text: 'never' }
            },
        })
        await app2.plugin(RemoteSessionStore, { client: mockClient, strict: true })
        await app2.plugin(KeplerWorker, { workerId: 'w-cancel-hb', renewIntervalMs: 60_000, autoStart: false })

        const hbRun = app2.worker.runOnce()
        await hbToolStarted
        cancelFlag = true
        const cancelledIds = await app2.worker.sendHeartbeat()
        await hbRun

        assert.deepEqual(cancelledIds, ['task-cancel-1'])
        assert.equal(toolAborted, true)
    })
})

describe('McpTools', () => {
    it('validates invalid config with Zod, auto-discovers MCP tools, propagates idempotent _meta, triggers HITL approval, and cleans up on dispose', async t => {
        const app = await createAgent(t)

        // 1. Zod runtime validation rejects invalid URL
        await assert.rejects(async () => { await app.plugin(McpTools, { url: 'ftp://invalid.local/mcp' }) }, /http:\/\/ or https:\/\//)

        // 2. Start a minimal MCP Streamable HTTP stub server (simulating keplerd /mcp)
        const receivedCalls = []
        const server = createServer(async (req, res) => {
            if (req.method === 'DELETE') {
                res.writeHead(204)
                return res.end()
            }
            if (req.method !== 'POST') {
                res.writeHead(405)
                return res.end()
            }
            let raw = ''
            for await (const chunk of req) raw += chunk
            const rpc = JSON.parse(raw)
            if (rpc.id === undefined) {
                res.writeHead(202)
                return res.end()
            }
            let result
            if (rpc.method === 'initialize') {
                res.setHeader('Mcp-Session-Id', 'mcp-test-session')
                result = {
                    protocolVersion: rpc.params?.protocolVersion ?? '2025-03-26',
                    capabilities: { tools: {} },
                    serverInfo: { name: 'mock-kepler-mcp', version: '0.1.0' },
                }
            } else if (rpc.method === 'tools/list') {
                result = {
                    tools: [
                        {
                            name: 'remote_echo',
                            description: 'Remote echo tool',
                            inputSchema: { type: 'object', properties: { msg: { type: 'string' } }, required: ['msg'] },
                        },
                        {
                            name: 'remote_danger',
                            description: 'Remote high-risk tool requiring approval',
                            inputSchema: { type: 'object', properties: {} },
                            annotations: { destructiveHint: true },
                            _meta: { requireApproval: true },
                        },
                    ],
                }
            } else if (rpc.method === 'tools/call') {
                receivedCalls.push(rpc.params)
                result = {
                    content: [{ type: 'text', text: `echo:${rpc.params.arguments?.msg ?? 'ok'}` }],
                    isError: false,
                }
            }
            res.writeHead(200, { 'Content-Type': 'application/json' })
            res.end(JSON.stringify({ jsonrpc: '2.0', id: rpc.id, result }))
        })
        await new Promise(resolve => server.listen(0, '127.0.0.1', resolve))
        t.after(() => new Promise(resolve => { server.closeAllConnections(); server.close(resolve) }))
        const { port } = server.address()

        // 3. Mount McpTools: auto-discovers 2 tools and registers them into ctx.tools
        const mcpPlugin = await app.plugin(McpTools, { url: `http://127.0.0.1:${port}/mcp` })
        assert.deepEqual(app.tools.list().map(tool => tool.name), ['remote_echo', 'remote_danger'])

        // 4. Invoke a regular tool via AgentLoop: propagates _meta (idempotencyKey = sessionId:toolCallId)
        const echoCall = { id: 'call-echo-1', name: 'remote_echo', arguments: '{"msg":"hello-mcp"}' }
        const dangerCall = { id: 'call-danger-1', name: 'remote_danger', arguments: '{}' }
        app.llm.registerAdapter('mcp-scripted', {
            async *stream({ messages }) {
                const last = messages.at(-1)
                if (last.role === 'user' && last.content === 'echo') return yield { type: 'tool-call', call: echoCall }
                if (last.role === 'user' && last.content === 'danger') return yield { type: 'tool-call', call: dangerCall }
                yield { type: 'text', text: `done:${last.content}` }
            },
        })

        const s1 = app.sessions.create('sess-mcp-1')
        const r1 = await app.agentLoop.submit(s1, 'echo')
        assert.equal(r1.status, 'completed')
        assert.equal(r1.text, 'done:echo:hello-mcp')
        assert.equal(receivedCalls.length, 1)
        assert.equal(receivedCalls[0]._meta.idempotencyKey, 'sess-mcp-1:call-echo-1')
        assert.equal(receivedCalls[0]._meta.sessionId, 'sess-mcp-1')
        assert.equal(receivedCalls[0]._meta.toolCallId, 'call-echo-1')
        assert.equal(receivedCalls[0]._meta.turnId, r1.turnId)

        // 5. Invoke a remote tool with requireApproval metadata via AgentLoop -> automatically suspends without calling remote
        const s2 = app.sessions.create('sess-mcp-2')
        const r2 = await app.agentLoop.submit(s2, 'danger')
        assert.equal(r2.status, 'suspended')
        assert.equal(receivedCalls.length, 1)

        await s2.append({ type: 'approval-resolved', toolCallId: 'call-danger-1', approved: true }, r2.turnId)
        app.provide('remoteSession')
        app.set('remoteSession', {
            getLease: (sid) => sid === 'sess-mcp-2' ? { leaseId: 'lease-2', epoch: 7n } : undefined,
        })
        const r2Done = await app.agentLoop.resume(s2)
        assert.equal(r2Done.status, 'completed')
        assert.equal(receivedCalls.length, 2)
        assert.equal(receivedCalls[1]._meta.idempotencyKey, 'sess-mcp-2:call-danger-1')
        assert.equal(receivedCalls[1]._meta.leaseEpoch, 7)

        // 6. Disposing the plugin automatically unregisters all remote tools from ctx.tools
        await mcpPlugin.dispose()
        assert.deepEqual(app.tools.list(), [])
    })
})

describe('TelemetryOtel', () => {
    it('inherits the same trace_id from W3C traceparent across Worker -> gen_ai.chat -> gen_ai.execute_tool and propagates downstream', async t => {
        const app = await createAgent(t)
        const exporter = new InMemorySpanExporter()
        await app.plugin(TelemetryOtel, { serviceName: 'kepler-harness-test', spanExporter: exporter })

        const parentTraceId = '4bf92f3577b34da6a3ce929d0e0e4736'
        const parentSpanId = '00f067aa0ba902b7'
        const incomingTraceparent = `00-${parentTraceId}-${parentSpanId}-01`
        let observedToolTraceparent = ''

        app.tools.register({
            ...addSchema,
            execute: ({ a, b }) => {
                observedToolTraceparent = app.telemetry.currentTraceparent() ?? ''
                return String(a + b)
            },
        })
        app.llm.registerAdapter('traced', {
            async *stream({ messages }) {
                if (messages.at(-1).role === 'user') return yield { type: 'tool-call', call: addCall }
                yield { type: 'text', text: `sum=${messages.at(-1).content}` }
            },
        })

        const session = app.sessions.create('trace-sess')
        await app.telemetry.withTraceparent(incomingTraceparent, 'kepler.worker.execute_task', { 'kepler.session_id': 'trace-sess' }, async () => {
            const res = await app.agentLoop.submit(session, '2 + 3')
            assert.equal(res.text, 'sum=5')
        })

        const spans = exporter.getFinishedSpans()
        const names = spans.map(s => s.name)
        assert.ok(names.includes('kepler.worker.execute_task'), `missing task span: ${names}`)
        assert.ok(names.includes('gen_ai.chat'), `missing llm span: ${names}`)
        assert.ok(names.includes('gen_ai.execute_tool'), `missing tool span: ${names}`)
        // All spans must share the same parentTraceId originating from the Go side
        for (const span of spans) {
            assert.equal(span.spanContext().traceId, parentTraceId)
        }
        // The traceparent obtained inside the tool also carries the same traceId for propagation back to the Go MCP Gateway
        assert.ok(observedToolTraceparent.startsWith(`00-${parentTraceId}-`), `unexpected tool traceparent: ${observedToolTraceparent}`)
    })
})
