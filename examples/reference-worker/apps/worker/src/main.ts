// Reference Connect-RPC Worker & Chaos Fixture entry point for Kepler:
// runs as a stateless headless Worker connected to keplerd (no standalone chat UI).
//
//   npm --prefix examples/reference-worker run start:worker
//
// Environment variables: KEPLER_URL (default http://127.0.0.1:8080), KEPLER_WORKER_ID,
//                        LLM_PROVIDER (openai|mock|deepseek),
//                        OPENAI_BASE_URL / KEPLER_MOCKLLM_URL, OPENAI_API_KEY, OPENAI_MODEL, KEPLER_MOCKLLM_SCENARIO,
//                        DEEPSEEK_API_KEY, DEEPSEEK_BASE_URL, DEEPSEEK_MODEL

import { Context } from '@deepseek-ai/cordis'
import * as agentSpine from '@kepler/agent-spine'
import * as deepseek from '@kepler/llm-deepseek'
import * as openai from '@kepler/llm-openai'
import RemoteSessionStore from '@kepler/session-remote'
import TelemetryOtel from '@kepler/telemetry-otel'
import McpTools from '@kepler/tools-mcp'
import KeplerWorker from '@kepler/worker'

const env = process.env
const app = new Context()

app.logger.exporter({
    export: ({ type, name, args }) => {
        const [format = '', ...rest] = args
        const line = `[${new Date().toLocaleTimeString('en-US', { hour12: false })}] ${type.toUpperCase()} ${name}`
        console[type === 'debug' ? 'log' : type](line, format, ...rest)
    },
})

const keplerUrl = env.KEPLER_URL ?? 'http://127.0.0.1:8080'
const openAIConfig = openai.openAIConfigFromEnv(env)
const deepseekApiKey = env.DEEPSEEK_API_KEY?.trim()
const activeProvider = openAIConfig ? (openAIConfig.provider ?? 'openai') : (deepseekApiKey ? 'deepseek' : undefined)

// 1. Core Cordis plugin spine
await app.plugin(agentSpine, {
    agent: activeProvider ? { provider: activeProvider } : {},
})

// 2. Model adapters (supports generic OpenAI-compatible / Mock LLM endpoints and DeepSeek preset)
if (openAIConfig) {
    await app.plugin(openai, openAIConfig)
    app.logger('worker-app').info(
        'Enabled OpenAI-compatible adapter: provider=%s, baseURL=%s, model=%s',
        openAIConfig.provider ?? 'openai',
        openAIConfig.baseURL,
        openAIConfig.model,
    )
} else if (deepseekApiKey) {
    await app.plugin(deepseek, { apiKey: deepseekApiKey, baseURL: env.DEEPSEEK_BASE_URL, model: env.DEEPSEEK_MODEL })
} else {
    app.logger('worker-app').warn('OPENAI_BASE_URL / KEPLER_MOCKLLM_URL / DEEPSEEK_API_KEY is not set; model adapter will be unavailable when receiving tasks')
}

// 3. Managed-mode plugins: OpenTelemetry tracing + MCP tool discovery + remote persistence + Worker task polling loop
await app.plugin(TelemetryOtel, {
    serviceName: env.KEPLER_OTEL_SERVICE_NAME ?? 'kepler-harness-worker',
    otlpEndpoint: env.KEPLER_OTLP_ENDPOINT,
})
if (env.KEPLER_MCP_ENABLED !== 'false') {
    const mcpUrl = env.KEPLER_MCP_URL ?? `${keplerUrl.replace(/\/+$/, '')}/mcp`
    const mcpHeaders: Record<string, string> = {}
    if (env.KEPLER_MCP_TOKEN?.trim()) {
        mcpHeaders['Authorization'] = `Bearer ${env.KEPLER_MCP_TOKEN.trim()}`
    }
    if (env.KEPLER_TENANT_ID?.trim()) {
        mcpHeaders['X-Kepler-Tenant'] = env.KEPLER_TENANT_ID.trim()
    }
    if (env.KEPLER_AGENT_ID?.trim()) {
        mcpHeaders['X-Kepler-Agent-Id'] = env.KEPLER_AGENT_ID.trim()
    }
    await app.plugin(McpTools, {
        url: mcpUrl,
        ...(Object.keys(mcpHeaders).length ? { headers: mcpHeaders } : {}),
    })
}
await app.plugin(RemoteSessionStore, { baseUrl: keplerUrl, strict: true })
await app.plugin(KeplerWorker, {
    workerId: env.KEPLER_WORKER_ID,
    capabilities: (env.KEPLER_CAPABILITIES ?? 'default').split(',').filter(Boolean),
})

app.logger('worker-app').info('Kepler Reference Worker started, target control plane: %s', keplerUrl)

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
    process.once(signal, async () => {
        await app.fiber.dispose()
        process.exit(0)
    })
}
