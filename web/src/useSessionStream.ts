import { useEffect, useReducer } from 'react'
import type { SessionEvent, SessionStatus } from './types.ts'
import { api } from './api.ts'

export interface StreamState {
    events: SessionEvent[]
    status: SessionStatus
    connected: boolean
}

type Action =
    | { type: 'reset' }
    | { type: 'open' }
    | { type: 'disconnect' }
    | { type: 'event'; event: SessionEvent }
    | { type: 'status'; status: SessionStatus }

const initial: StreamState = { events: [], status: 'idle', connected: false }

function reducer(state: StreamState, action: Action): StreamState {
    switch (action.type) {
        case 'reset':
            return initial
        case 'open':
            return { ...state, connected: true }
        case 'disconnect':
            return { ...state, connected: false }
        case 'event': {
            if (state.events.length && action.event.seq <= state.events.at(-1)!.seq) return state
            return { ...state, events: [...state.events, action.event] }
        }
        case 'status':
            return { ...state, status: action.status }
    }
}

export function useSessionStream(sessionId: string | null): StreamState {
    const [state, dispatch] = useReducer(reducer, initial)

    useEffect(() => {
        dispatch({ type: 'reset' })
        if (!sessionId) return
        const source = new EventSource(api.eventsUrl(sessionId))
        source.onopen = () => dispatch({ type: 'open' })
        source.onerror = () => dispatch({ type: 'disconnect' })
        source.addEventListener('event', raw => {
            const event = JSON.parse((raw as MessageEvent).data) as SessionEvent
            dispatch({ type: 'event', event })
        })
        source.addEventListener('status', raw => {
            const data = JSON.parse((raw as MessageEvent).data) as { status: SessionStatus }
            dispatch({ type: 'status', status: data.status })
        })
        return () => source.close()
    }, [sessionId])

    return state
}
