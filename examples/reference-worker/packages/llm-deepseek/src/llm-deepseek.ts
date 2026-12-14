import type { Context } from '@deepseek-ai/cordis'
import {
    OpenAICompatibleAdapter,
    type MalformedSseMode,
    type ModelCapabilities,
    type OpenAICompatibleConfig,
    type RetryConfig,
} from '@kepler/llm-openai'

export interface Config {
    apiKey: string
    baseURL?: string
    model?: string
    headers?: Record<string, string>
    getHeaders?: () => Record<string, string> | undefined
    capabilities?: ModelCapabilities
    retry?: RetryConfig
    malformedSseMode?: MalformedSseMode
    extraBody?: Record<string, unknown>
}

export const DEEPSEEK_DEFAULTS = {
    baseURL: 'https://api.deepseek.com',
    model: 'deepseek-flash',
    provider: 'deepseek',
    label: 'DeepSeek',
    capabilities: {
        streaming: true,
        toolCalling: true,
        // Kepler's tool-call history stores only calls and results, without reasoning_content.
        disableThinkingOnTools: true,
        includeUsage: false,
        validateToolArguments: true,
    } satisfies Required<ModelCapabilities>,
} as const

export const name = 'llm-deepseek'
export const inject = ['llm']

export function createDeepSeekConfig(config: Config): OpenAICompatibleConfig {
    if (!config?.apiKey?.trim()) throw new Error('DeepSeek API key is required')
    return {
        apiKey: config.apiKey,
        baseURL: config.baseURL ?? DEEPSEEK_DEFAULTS.baseURL,
        model: config.model ?? DEEPSEEK_DEFAULTS.model,
        provider: DEEPSEEK_DEFAULTS.provider,
        label: DEEPSEEK_DEFAULTS.label,
        headers: config.headers,
        getHeaders: config.getHeaders,
        capabilities: {
            ...DEEPSEEK_DEFAULTS.capabilities,
            ...config.capabilities,
        },
        retry: config.retry,
        malformedSseMode: config.malformedSseMode,
        extraBody: config.extraBody,
    }
}

export class DeepSeekAdapter extends OpenAICompatibleAdapter {
    constructor(config: Config) {
        super(createDeepSeekConfig(config))
    }
}

export function apply(ctx: Context, config: Config) {
    const adapter = new DeepSeekAdapter({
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
    ctx.effect(() => ctx.llm.registerAdapter('deepseek', adapter))
}
