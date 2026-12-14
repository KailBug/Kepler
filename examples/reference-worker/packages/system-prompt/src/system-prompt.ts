// System prompt is not a hardcoded string; multiple plugins each contribute sections that build() combines into the final prompt.

import {type Context, Service} from '@deepseek-ai/cordis'

declare module '@deepseek-ai/cordis' {
    interface Context {
        systemPrompt: SystemPrompt
    }
}

export interface Config {
    // Persona configuration
    persona?: string
}

export interface PromptSection {
    id: string
    // Lower values appear earlier
    order: number
    render(): string | undefined
}

export class SystemPrompt extends Service {
    private sections = new Map<string, PromptSection>()

    constructor(ctx: Context, config: Config = {}) {
        super(ctx, 'systemPrompt')
        const persona = config.persona ?? 'You are an AI assistant. Your name is Kepler. Call tools when needed to obtain information.'
        ctx.effect(() => this.section({id: 'persona', order: 0, render: () => persona}))
    }
    // Other plugins call this to contribute a prompt section. Returns a dispose callback.
    section(section: PromptSection) {
        this.sections.set(section.id, section)
        return () => this.sections.delete(section.id)
    }

    // Build the full system prompt
    build() {
        return [...this.sections.values()]
            .sort((a, b) => a.order - b.order)
            .map(s => s.render())
            .filter(Boolean)
            .join('\n\n')
    }
}

export default SystemPrompt
