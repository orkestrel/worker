// Traces: src/core/Worker.ts:197-230
// Traces: src/server/Thread.ts:63-119

interface WorkerTeardownBarrierState {
	workerPhase: 'live' | 'queueDestroying' | 'poolDestroying' | 'done'
	queueDone: boolean
	poolDone: boolean
	emitterDestroyed: boolean
	threadAlive: boolean
	threadWasDead: boolean
}

const state: WorkerTeardownBarrierState = {
	workerPhase: 'live',
	queueDone: false,
	poolDone: false,
	emitterDestroyed: false,
	threadAlive: true,
	threadWasDead: false,
}

export function startDestroy(): void {
	if (state.workerPhase !== 'live') return
	state.workerPhase = 'queueDestroying'
}

export function finishQueueDestroy(): void {
	if (state.workerPhase !== 'queueDestroying') return
	state.queueDone = true
	state.workerPhase = 'poolDestroying'
}

export function finishPoolDestroy(): void {
	if (state.workerPhase !== 'poolDestroying') return
	state.poolDone = true
	state.emitterDestroyed = true
	state.workerPhase = 'done'
}

export function threadDie(): void {
	if (!state.threadAlive) return
	state.threadAlive = false
	state.threadWasDead = true
}

export function threadOnline(): void {
	if (!state.threadAlive) return
}

export function poolDestroysAfterQueue(): boolean {
	return !state.poolDone || state.queueDone
}

export function emitterDestroysLast(): boolean {
	return !state.emitterDestroyed || (state.queueDone && state.poolDone)
}

export function threadDeathIsTerminal(): boolean {
	return !state.threadWasDead || !state.threadAlive
}
