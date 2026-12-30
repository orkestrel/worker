// Traces: src/server/Job.ts:141-239
// Traces: src/server/Job.ts:245-296
// Traces: src/browser/BrowserJob.ts:123-227
// Traces: src/browser/BrowserJob.ts:233-261

interface JobGraceDrainState {
	phase: 'running' | 'guarding' | 'draining' | 'settled'
	outcome: 'none' | 'fulfilled' | 'rejected'
	outcomeAtEvict: 'none' | 'fulfilled' | 'rejected'
	listenersAttached: boolean
	timerArmed: boolean
	threadEvicted: boolean
	drainStartedOnValidReply: boolean
}

const state: JobGraceDrainState = {
	phase: 'running',
	outcome: 'none',
	outcomeAtEvict: 'none',
	listenersAttached: true,
	timerArmed: false,
	threadEvicted: false,
	drainStartedOnValidReply: false,
}

export function receiveValidReply(): void {
	if (state.phase !== 'running') return
	state.phase = 'guarding'
	state.listenersAttached = false
}

export function guardComplete(ok: 'pass' | 'fail'): void {
	if (state.phase !== 'guarding') return
	state.phase = 'settled'
	state.listenersAttached = false
	state.timerArmed = false
	state.outcome = ok === 'pass' ? 'fulfilled' : 'rejected'
}

export function abortSignal(grace: 'zero' | 'positive'): void {
	if (!state.listenersAttached) return
	if (state.phase !== 'running' && state.phase !== 'guarding') return
	if (state.phase === 'guarding') {
		state.drainStartedOnValidReply = true
	}
	if (grace === 'zero') {
		state.phase = 'settled'
		state.outcome = 'rejected'
		state.listenersAttached = false
		state.timerArmed = false
		state.threadEvicted = true
		return
	}
	state.phase = 'draining'
	state.timerArmed = true
}

export function drainReply(): void {
	if (state.phase !== 'draining') return
	state.phase = 'settled'
	state.outcome = 'rejected'
	state.listenersAttached = false
	state.timerArmed = false
}

export function graceExpire(): void {
	if (state.phase !== 'draining') return
	state.phase = 'settled'
	state.outcome = 'rejected'
	state.listenersAttached = false
	state.timerArmed = false
	state.threadEvicted = true
}

export function malformedOrMessageError(): void {
	if (state.phase !== 'running' && state.phase !== 'draining') return
	state.outcomeAtEvict = state.outcome
	state.phase = 'settled'
	state.outcome = 'rejected'
	state.listenersAttached = false
	state.timerArmed = false
	state.threadEvicted = true
}

export function noDrainAfterValidReply(): boolean {
	return !state.drainStartedOnValidReply
}

export function noTimerArmedWhenSettled(): boolean {
	return state.phase !== 'settled' || !state.timerArmed
}

export function noListenersWhenSettled(): boolean {
	return state.phase !== 'settled' || !state.listenersAttached
}

export function noEvictAfterFulfilled(): boolean {
	return (
		(state.outcome !== 'fulfilled' && state.outcomeAtEvict !== 'fulfilled') || !state.threadEvicted
	)
}
