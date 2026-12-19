// Server-test setup — node-only helpers, loaded after `setup.ts` for the node
// `src:server` project. `node:fs` / `node:os` / `node:path` imports belong here,
// never in `setup.ts`.

import type { QueueInterface } from '@orkestrel/queue'
import type { MatrixCase, StateScenario, TLACase } from '@orkestrel/test'
import type { NodeThread, NodeWorkerOptions } from '@src/server'
import type { RecorderInterface, TeardownInterface } from '@orkestrel/test'
import type { ScratchInterface } from '@orkestrel/test/server'
import assert from 'node:assert/strict'
import { Worker as ThreadWorker } from 'node:worker_threads'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { arrayOf, isNumber, isRecord, isString } from '@orkestrel/contract'
import { resolveRoot, waitForCondition } from '@orkestrel/test'
import { createScratch } from '@orkestrel/test/server'
import { createWorker } from '@src/core'
import { createThread, Job } from '@src/server'
import { Thread } from '../src/server/Thread.js'

/** Posts one valid raw run envelope to a real worker thread. */
export function postRun(thread: ThreadWorker, id: string, job: string, input: unknown): void {
	thread.postMessage({ id, job, command: 'run', input })
}

// The one worker-fixture URL builder for the whole suite, anchored to the workspace root
// rather than to a caller's module URL, so every test file resolves the same directory
// without redeclaring a local factory.
export function buildFixtureURL(name: string): URL {
	return new URL(`tests/src/server/fixtures/${name}`, resolveRoot(import.meta))
}

/** Creates a success listener that resolves its result and then throws. */
export function createThrowingSuccess(
	resolve: (value: readonly [id: string, result: number]) => void,
): (id: string, result: number) => void {
	return (id, result) => {
		resolve([id, result])
		throw new Error('listener-boom')
	}
}

// A fresh on-disk JSON-store path under an owned scratch directory, returned with the
// scratch that owns it. Used by the `createJSONQueueStore` tests, which need real file
// persistence across a store reopen. Register `scratch.destroy` as a disposer so no temp
// file leaks.
export function tempDatabasePath(): { readonly path: string; readonly scratch: ScratchInterface } {
	const scratch = createScratch({ prefix: 'worker-store-' })
	return { path: join(scratch.path, 'store.json'), scratch }
}

/** Records each property read against getter-backed Node worker options. */
export class NodeWorkerOptionsProbe<TInput, TResult> implements NodeWorkerOptions<TInput, TResult> {
	#values: Required<NodeWorkerOptions<TInput, TResult>>
	readonly #reads: RecorderInterface<readonly [property: keyof NodeWorkerOptions<TInput, TResult>]>

	constructor(
		values: Required<NodeWorkerOptions<TInput, TResult>>,
		reads: RecorderInterface<readonly [property: keyof NodeWorkerOptions<TInput, TResult>]>,
	) {
		this.#values = values
		this.#reads = reads
	}

	get on(): Required<NodeWorkerOptions<TInput, TResult>>['on'] {
		this.#reads.handler('on')
		return this.#values.on
	}

	get error(): Required<NodeWorkerOptions<TInput, TResult>>['error'] {
		this.#reads.handler('error')
		return this.#values.error
	}

	get script(): string | URL {
		this.#reads.handler('script')
		return this.#values.script
	}

	get input(): NodeWorkerOptions<TInput, TResult>['input'] {
		this.#reads.handler('input')
		return this.#values.input
	}

	get result(): NodeWorkerOptions<TInput, TResult>['result'] {
		this.#reads.handler('result')
		return this.#values.result
	}

	get workerData(): Required<NodeWorkerOptions<TInput, TResult>>['workerData'] {
		this.#reads.handler('workerData')
		return this.#values.workerData
	}

	get concurrency(): Required<NodeWorkerOptions<TInput, TResult>>['concurrency'] {
		this.#reads.handler('concurrency')
		return this.#values.concurrency
	}

	get retries(): Required<NodeWorkerOptions<TInput, TResult>>['retries'] {
		this.#reads.handler('retries')
		return this.#values.retries
	}

	get timeout(): Required<NodeWorkerOptions<TInput, TResult>>['timeout'] {
		this.#reads.handler('timeout')
		return this.#values.timeout
	}

	get grace(): Required<NodeWorkerOptions<TInput, TResult>>['grace'] {
		this.#reads.handler('grace')
		return this.#values.grace
	}

	get store(): Required<NodeWorkerOptions<TInput, TResult>>['store'] {
		this.#reads.handler('store')
		return this.#values.store
	}

	replace(values: Required<NodeWorkerOptions<TInput, TResult>>): void {
		this.#values = values
	}
}

/**
 * Views a `NodeWorkerOptionsProbe` as a plain object whose own getters read through the probe.
 *
 * @remarks
 * `NodeWorker` resolves its option bag through `resolveOptions`, which refuses a class instance, so
 * the probe's prototype getters cannot be passed directly. Each own getter here forwards to the
 * probe, so every read stays recorded and `replace` stays observable.
 */
export function viewNodeWorkerOptions<TInput, TResult>(
	probe: NodeWorkerOptionsProbe<TInput, TResult>,
): NodeWorkerOptions<TInput, TResult> {
	return {
		get on() {
			return probe.on
		},
		get error() {
			return probe.error
		},
		get script() {
			return probe.script
		},
		get input() {
			return probe.input
		},
		get result() {
			return probe.result
		},
		get workerData() {
			return probe.workerData
		},
		get concurrency() {
			return probe.concurrency
		},
		get retries() {
			return probe.retries
		},
		get timeout() {
			return probe.timeout
		},
		get grace() {
			return probe.grace
		},
		get store() {
			return probe.store
		},
	}
}

/** Represents a pending reply from a real worker thread with stable listener identities. */
export class ThreadReply {
	readonly #thread: ThreadWorker
	readonly #id: string
	readonly #promise: Promise<Readonly<Record<string, unknown>>>
	readonly #resolve: (value: Readonly<Record<string, unknown>>) => void
	readonly #reject: (reason?: unknown) => void
	readonly #messageHandler: (value: unknown) => void
	readonly #failHandler: (error: Error) => void
	readonly #exitHandler: (code: number) => void
	#settled = false

	constructor(thread: ThreadWorker, id: string) {
		this.#thread = thread
		this.#id = id
		const settlement = Promise.withResolvers<Readonly<Record<string, unknown>>>()
		this.#promise = settlement.promise
		this.#resolve = settlement.resolve
		this.#reject = settlement.reject
		this.#messageHandler = this.#message.bind(this)
		this.#failHandler = this.#fail.bind(this)
		this.#exitHandler = this.#exit.bind(this)
		this.#thread.on('message', this.#messageHandler)
		this.#thread.once('messageerror', this.#failHandler)
		this.#thread.once('error', this.#failHandler)
		this.#thread.once('exit', this.#exitHandler)
	}

	get promise(): Promise<Readonly<Record<string, unknown>>> {
		return this.#promise
	}

	#message(value: unknown): void {
		if (this.#settled || !isRecord(value) || value.id !== this.#id) return
		this.#settled = true
		this.#detach()
		this.#resolve(Object.freeze({ ...value }))
	}

	#exit(code: number): void {
		this.#fail(new Error(`worker thread exited before replying (code ${String(code)})`))
	}

	#fail(error: Error): void {
		if (this.#settled) return
		this.#settled = true
		this.#detach()
		this.#reject(error)
	}

	#detach(): void {
		this.#thread.off('message', this.#messageHandler)
		this.#thread.off('messageerror', this.#failHandler)
		this.#thread.off('error', this.#failHandler)
		this.#thread.off('exit', this.#exitHandler)
	}
}
/** Represents the structured input accepted by the payload fixture. */
export interface WorkerPayload {
	readonly token: string
}

/** Represents a Node worker facade registered for unconditional cleanup. */
export interface DisposableNodeWorker {
	destroy(): Promise<void>
}

/** Narrows an even input for the raw thread guard proofs. */
export function isEven(value: unknown): value is number {
	return isNumber(value) && value % 2 === 0
}

/** Throws on the input value used to exercise guard failure containment. */
export function isThrowingInput(value: unknown): value is number {
	if (value === 1) throw new Error('input-guard-boom')
	return isNumber(value)
}

/** Throws on the result value used to exercise guard failure containment. */
export function isThrowingResult(value: unknown): value is number {
	if (value === 2) throw new Error('result-guard-boom')
	return isNumber(value)
}

/** Narrows the structured payload used by the cloning proof. */
export function isWorkerPayload(value: unknown): value is WorkerPayload {
	return isRecord(value) && typeof value.token === 'string'
}

/** Narrows the array returned by a real thread fixture. */
export const isWorkerNumberArray = arrayOf(isNumber)

/** Registers facade disposal even when a later assertion throws. */
export function trackNodeWorker<T extends DisposableNodeWorker>(
	teardown: TeardownInterface,
	worker: T,
): T {
	teardown.add(() => worker.destroy())
	return worker
}

/** Registers termination of a real worker thread. */
export function trackFixtureThread(
	teardown: TeardownInterface,
	thread: ThreadWorker,
): ThreadWorker {
	teardown.add(async () => {
		await thread.terminate()
	})
	return thread
}

/** Spawns and registers a worker fixture entry. */
export function spawnFixtureThread(teardown: TeardownInterface, name: string): ThreadWorker {
	return trackFixtureThread(teardown, new ThreadWorker(buildFixtureURL(name)))
}

/** Lists every lifecycle state of a `Worker` instance. */
export const WORKER_LIFECYCLE_STATES = Object.freeze([
	'running',
	'paused',
	'stopped',
	'stopped-paused',
	'aborted',
	'destroyed',
] as const)

/** Lists every lifecycle event of a `Worker` instance. */
export const WORKER_LIFECYCLE_EVENTS = Object.freeze([
	'enqueue',
	'pause',
	'resume',
	'stop',
	'start',
	'clear',
	'abort',
	'destroy',
] as const)

/** Lists every lifecycle state of a `Thread` instance. */
export const THREAD_LIFECYCLE_STATES = Object.freeze(['spawning', 'alive', 'dead'] as const)

/** Lists every lifecycle event of a `Thread` instance. */
export const THREAD_LIFECYCLE_EVENTS = Object.freeze([
	'online',
	'error',
	'messageerror',
	'exit',
	'evict',
] as const)

/** Lists every thread-liveness condition in `job.md`. */
export const JOB_THREAD_STATES = Object.freeze(['alive', 'dead'] as const)

/** Lists every signal condition in `job.md`. */
export const JOB_SIGNAL_STATES = Object.freeze(['active', 'aborted'] as const)

/** Lists every inbound event category in `job.md`. */
export const JOB_INBOUND_EVENTS = Object.freeze([
	'absent',
	'ok-valid',
	'ok-invalid',
	'error-reply',
	'malformed',
	'messageerror',
	'thread-error',
	'thread-exit',
] as const)

/** Maps rationale prose concepts to condition columns for `worker.md`. */
export const WORKER_SPOKEN_PATTERNS: ReadonlyArray<readonly [RegExp, readonly string[]]> =
	Object.freeze([
		[/\bpaused\b/i, ['from', 'event']],
		[/\bstopped\b/i, ['from', 'event']],
		[/\baborted\b/i, ['from', 'event']],
		[/\bdestroyed\b/i, ['from', 'event']],
	])

/** Maps rationale prose concepts to condition columns for `thread.md`. */
export const THREAD_SPOKEN_PATTERNS: ReadonlyArray<readonly [RegExp, readonly string[]]> =
	Object.freeze([
		[/\bspawn(?:ing)?\b/i, ['from']],
		[/\bdead\b/i, ['from']],
		[/\beviction\b/i, ['event']],
	])

/** Maps rationale prose concepts to condition columns for `job.md`. */
export const JOB_SPOKEN_PATTERNS: ReadonlyArray<readonly [RegExp, readonly string[]]> =
	Object.freeze([
		[/\bdead\b/i, ['threadState']],
		[/\baborted\b/i, ['signalState']],
		[/\bmalformed\b/i, ['inbound']],
	])

/** Names one lifecycle state of a `Worker`. */
export type WorkerLifecycleState = (typeof WORKER_LIFECYCLE_STATES)[number]

/** Names one lifecycle event of a `Worker`. */
export type WorkerLifecycleEvent = (typeof WORKER_LIFECYCLE_EVENTS)[number]

/** Names one lifecycle state of a `Thread`. */
export type ThreadLifecycleState = (typeof THREAD_LIFECYCLE_STATES)[number]

/** Names one lifecycle event of a `Thread`. */
export type ThreadLifecycleEvent = (typeof THREAD_LIFECYCLE_EVENTS)[number]

/** Holds test context for sequential `Worker` lifecycle scenarios. */
export interface WorkerLifecycleContext {
	readonly worker: QueueInterface<number, number>
	readonly recordOutcome: (outcome: string) => void
	readonly readOutcome: () => string
}

/** Holds test context for sequential `Thread` lifecycle scenarios. */
export interface ThreadLifecycleContext {
	readonly current: () => NodeThread | undefined
	readonly assign: (thread: NodeThread) => void
	readonly recordReadiness: (state: string) => void
	readonly readReadiness: () => string
	readonly cleanup: () => Promise<void>
}

/** Creates an isolated context holding a live `Worker` for one lifecycle scenario. */
export function createWorkerScenarioContext(): WorkerLifecycleContext {
	const holder: { outcome: string } = { outcome: 'none' }
	return {
		worker: createWorker<number, number, number>({
			pool: { create: () => 1 },
			handler: (input) => input * 2,
		}),
		recordOutcome: (outcome) => {
			holder.outcome = outcome
		},
		readOutcome: () => holder.outcome,
	}
}

/** Creates an isolated context holding a live `NodeThread` for one lifecycle scenario. */
export function createThreadScenarioContext(): ThreadLifecycleContext {
	const holder: { thread: NodeThread | undefined; readiness: string } = {
		thread: undefined,
		readiness: 'pending',
	}
	return {
		current: () => holder.thread,
		assign: (thread) => {
			holder.thread = thread
		},
		recordReadiness: (state) => {
			holder.readiness = state
		},
		readReadiness: () => holder.readiness,
		cleanup: async () => {
			if (holder.thread !== undefined) await holder.thread.worker.terminate()
		},
	}
}

/** Lists sequential `StateScenario` transitions proving the `Worker` lifecycle. */
export const WORKER_SCENARIOS: ReadonlyArray<
	StateScenario<WorkerLifecycleState, WorkerLifecycleEvent, WorkerLifecycleContext>
> = Object.freeze([
	{
		transition: {
			name: 'enqueue on running worker',
			from: 'running',
			event: 'enqueue',
			to: 'running',
		},
		arrange: () => {},
		act: async (context) => {
			const value = await context.worker.enqueue(21)
			context.recordOutcome(value === 42 ? 'accepted' : 'unexpected')
		},
		assert: async (context) => {
			assert.equal(context.readOutcome(), 'accepted')
			assert.equal(context.worker.paused, false)
			assert.equal(context.worker.stopped, false)
			await context.worker.destroy()
		},
	},
	{
		transition: { name: 'pause running worker', from: 'running', event: 'pause', to: 'paused' },
		arrange: () => {},
		act: (context) => {
			context.worker.pause()
			context.recordOutcome('suspended')
		},
		assert: async (context) => {
			assert.equal(context.readOutcome(), 'suspended')
			assert.equal(context.worker.paused, true)
			assert.equal(context.worker.stopped, false)
			await context.worker.destroy()
		},
	},
	{
		transition: { name: 'resume paused worker', from: 'paused', event: 'resume', to: 'running' },
		arrange: (context) => {
			context.worker.pause()
		},
		act: (context) => {
			context.worker.resume()
			context.recordOutcome('resumed')
		},
		assert: async (context) => {
			assert.equal(context.readOutcome(), 'resumed')
			assert.equal(context.worker.paused, false)
			assert.equal(context.worker.stopped, false)
			await context.worker.destroy()
		},
	},
	{
		transition: { name: 'clear paused worker', from: 'paused', event: 'clear', to: 'paused' },
		arrange: (context) => {
			context.worker.pause()
		},
		act: async (context) => {
			const pending = context.worker.enqueue(5).then(
				() => 'unexpected',
				() => 'cleared',
			)
			await context.worker.clear()
			context.recordOutcome(await pending)
		},
		assert: async (context) => {
			assert.equal(context.readOutcome(), 'cleared')
			assert.equal(context.worker.paused, true)
			assert.equal(context.worker.count, 0)
			await context.worker.destroy()
		},
	},
	{
		transition: { name: 'stop running worker', from: 'running', event: 'stop', to: 'stopped' },
		arrange: () => {},
		act: async (context) => {
			await context.worker.stop()
			context.recordOutcome('halted')
		},
		assert: async (context) => {
			assert.equal(context.readOutcome(), 'halted')
			assert.equal(context.worker.stopped, true)
			assert.equal(context.worker.paused, false)
			await context.worker.destroy()
		},
	},
	{
		transition: { name: 'start stopped worker', from: 'stopped', event: 'start', to: 'running' },
		arrange: async (context) => {
			await context.worker.stop()
		},
		act: (context) => {
			context.worker.start()
			context.recordOutcome('restarted')
		},
		assert: async (context) => {
			assert.equal(context.readOutcome(), 'restarted')
			assert.equal(context.worker.stopped, false)
			assert.equal(context.worker.paused, false)
			await context.worker.destroy()
		},
	},
	{
		transition: {
			name: 'stop paused worker into stopped-paused',
			from: 'paused',
			event: 'stop',
			to: 'stopped-paused',
		},
		arrange: (context) => {
			context.worker.pause()
		},
		act: async (context) => {
			await context.worker.stop()
			context.recordOutcome('halted')
		},
		assert: async (context) => {
			assert.equal(context.readOutcome(), 'halted')
			assert.equal(context.worker.stopped, true)
			assert.equal(context.worker.paused, true)
			await context.worker.destroy()
		},
	},
	{
		transition: {
			name: 'start stopped-paused worker back to paused',
			from: 'stopped-paused',
			event: 'start',
			to: 'paused',
		},
		arrange: async (context) => {
			context.worker.pause()
			await context.worker.stop()
		},
		act: (context) => {
			context.worker.start()
			context.recordOutcome('restarted')
		},
		assert: async (context) => {
			assert.equal(context.readOutcome(), 'restarted')
			assert.equal(context.worker.stopped, false)
			assert.equal(context.worker.paused, true)
			await context.worker.destroy()
		},
	},
	{
		transition: { name: 'abort running worker', from: 'running', event: 'abort', to: 'aborted' },
		arrange: () => {},
		act: async (context) => {
			await context.worker.abort(new Error('abort-op'))
			context.recordOutcome('aborted')
		},
		assert: async (context) => {
			assert.equal(context.readOutcome(), 'aborted')
			assert.equal(context.worker.stopped, true)
			context.worker.start()
			assert.equal(context.worker.stopped, true)
			await context.worker.destroy()
		},
	},
	{
		transition: {
			name: 'destroy aborted worker',
			from: 'aborted',
			event: 'destroy',
			to: 'destroyed',
		},
		arrange: async (context) => {
			await context.worker.abort()
		},
		act: async (context) => {
			await context.worker.destroy()
			context.recordOutcome('disposed')
		},
		assert: async (context) => {
			assert.equal(context.readOutcome(), 'disposed')
			await assert.rejects(context.worker.enqueue(1))
		},
	},
])

/** Lists sequential `StateScenario` transitions proving the `Thread` lifecycle. */
export const THREAD_SCENARIOS: ReadonlyArray<
	StateScenario<ThreadLifecycleState, ThreadLifecycleEvent, ThreadLifecycleContext>
> = Object.freeze([
	{
		transition: { name: 'online during spawn', from: 'spawning', event: 'online', to: 'alive' },
		arrange: () => {},
		act: async (context) => {
			const thread = await createThread(buildFixtureURL('double.ts'))
			context.assign(thread)
			context.recordReadiness('resolved')
		},
		assert: async (context) => {
			assert.equal(context.readReadiness(), 'resolved')
			assert.equal(context.current()?.alive, true)
			assert.equal(context.current()?.death, undefined)
			await context.cleanup()
		},
	},
	{
		transition: { name: 'exit during spawn', from: 'spawning', event: 'exit', to: 'dead' },
		arrange: () => {},
		act: async (context) => {
			const thread = new Thread(buildFixtureURL('double.ts'))
			context.assign(thread)
			const termination = thread.worker.terminate()
			await assert.rejects(thread.ready)
			await termination
			context.recordReadiness('rejected')
		},
		assert: (context) => {
			assert.equal(context.readReadiness(), 'rejected')
			assert.equal(context.current()?.alive, false)
			assert.notEqual(context.current()?.death, undefined)
		},
	},
	{
		transition: { name: 'exit on alive thread', from: 'alive', event: 'exit', to: 'dead' },
		arrange: async (context) => {
			context.assign(await createThread(buildFixtureURL('double.ts')))
		},
		act: async (context) => {
			await context.current()?.worker.terminate()
			context.recordReadiness('resolved')
		},
		assert: (context) => {
			assert.equal(context.readReadiness(), 'resolved')
			assert.equal(context.current()?.alive, false)
			assert.notEqual(context.current()?.death, undefined)
		},
	},
	{
		transition: { name: 'error on alive thread', from: 'alive', event: 'error', to: 'dead' },
		arrange: async (context) => {
			context.assign(await createThread(buildFixtureURL('double.ts')))
		},
		act: (context) => {
			context.current()?.worker.emit('error', new Error('thread-boom'))
			context.recordReadiness('resolved')
		},
		assert: async (context) => {
			assert.equal(context.readReadiness(), 'resolved')
			assert.equal(context.current()?.alive, false)
			assert.equal(context.current()?.death?.message, 'thread-boom')
			await context.cleanup()
		},
	},
	{
		transition: {
			name: 'messageerror on alive thread',
			from: 'alive',
			event: 'messageerror',
			to: 'dead',
		},
		arrange: async (context) => {
			context.assign(await createThread(buildFixtureURL('double.ts')))
		},
		act: (context) => {
			context.current()?.worker.emit('messageerror', new Error('wire-boom'))
			context.recordReadiness('resolved')
		},
		assert: async (context) => {
			assert.equal(context.readReadiness(), 'resolved')
			assert.equal(context.current()?.alive, false)
			assert.equal(context.current()?.death?.message, 'wire-boom')
			await context.cleanup()
		},
	},
])

/** Runs one real `Job` dispatch against a `NodeThread` and records settlement and eviction. */
export async function observeJobDispatch(
	label: string,
	subject: Readonly<Record<string, string>>,
	drive: () => Promise<{
		readonly settlement: 'fulfilled' | 'rejected'
		readonly evicted: boolean
	}>,
): Promise<MatrixCase> {
	const result = await drive()
	return {
		label,
		subject,
		observed: {
			settlement: result.settlement,
			threadEvicted: result.evicted ? 'yes' : 'no',
		},
	}
}

/** Builds the complete set of real `MatrixCase` observations proving `job.md`. */
export async function buildJobMatrixCases(): Promise<readonly MatrixCase[]> {
	return [
		await observeJobDispatch(
			'dead thread rejects without evicting',
			{ threadState: 'dead', signalState: 'active', inbound: 'absent' },
			async () => {
				const thread = await createThread(buildFixtureURL('double.ts'))
				await thread.worker.terminate()
				const controller = new AbortController()
				const [settled] = await Promise.allSettled([
					new Job(thread, {
						input: 1,
						context: { id: 'j-dead', signal: controller.signal },
						result: isNumber,
					}).promise,
				])
				return {
					settlement: settled?.status === 'fulfilled' ? 'fulfilled' : 'rejected',
					evicted: false,
				}
			},
		),
		await observeJobDispatch(
			'aborted signal evicts and terminates live thread',
			{ threadState: 'alive', signalState: 'aborted', inbound: 'absent' },
			async () => {
				const thread = await createThread(buildFixtureURL('slow.ts'))
				const aliveAtExit = { value: true }
				thread.worker.prependOnceListener('exit', () => {
					aliveAtExit.value = thread.alive
				})
				try {
					const controller = new AbortController()
					const pending = new Job(thread, {
						input: 5_000,
						context: { id: 'j-abort', signal: controller.signal },
						result: isNumber,
					}).promise
					controller.abort(new Error('cancel'))
					const [settled] = await Promise.allSettled([pending])
					return {
						settlement: settled?.status === 'fulfilled' ? 'fulfilled' : 'rejected',
						evicted: !aliveAtExit.value && thread.worker.threadId === -1,
					}
				} finally {
					await thread.worker.terminate()
				}
			},
		),
		await observeJobDispatch(
			'valid ok reply fulfills and keeps thread alive',
			{ threadState: 'alive', signalState: 'active', inbound: 'ok-valid' },
			async () => {
				const thread = await createThread(buildFixtureURL('double.ts'))
				try {
					const controller = new AbortController()
					const [settled] = await Promise.allSettled([
						new Job(thread, {
							input: 21,
							context: { id: 'j-ok', signal: controller.signal },
							result: isNumber,
						}).promise,
					])
					return {
						settlement: settled?.status === 'fulfilled' ? 'fulfilled' : 'rejected',
						evicted: !thread.alive,
					}
				} finally {
					await thread.worker.terminate()
				}
			},
		),
		await observeJobDispatch(
			'invalid result guard rejects and keeps thread alive',
			{ threadState: 'alive', signalState: 'active', inbound: 'ok-invalid' },
			async () => {
				const thread = await createThread(buildFixtureURL('double.ts'))
				try {
					const controller = new AbortController()
					const [settled] = await Promise.allSettled([
						new Job(thread, {
							input: 21,
							context: { id: 'j-bad-res', signal: controller.signal },
							result: isString,
						}).promise,
					])
					return {
						settlement: settled?.status === 'fulfilled' ? 'fulfilled' : 'rejected',
						evicted: !thread.alive,
					}
				} finally {
					await thread.worker.terminate()
				}
			},
		),
		await observeJobDispatch(
			'worker error reply rejects and keeps thread alive',
			{ threadState: 'alive', signalState: 'active', inbound: 'error-reply' },
			async () => {
				const thread = await createThread(buildFixtureURL('fail.ts'))
				try {
					const controller = new AbortController()
					const [settled] = await Promise.allSettled([
						new Job(thread, {
							input: 1,
							context: { id: 'j-err-reply', signal: controller.signal },
							result: isNumber,
						}).promise,
					])
					return {
						settlement: settled?.status === 'fulfilled' ? 'fulfilled' : 'rejected',
						evicted: !thread.alive,
					}
				} finally {
					await thread.worker.terminate()
				}
			},
		),
		await observeJobDispatch(
			'malformed reply evicts and terminates thread',
			{ threadState: 'alive', signalState: 'active', inbound: 'malformed' },
			async () => {
				const thread = await createThread(buildFixtureURL('malformed.ts'))
				const aliveAtExit = { value: true }
				thread.worker.prependOnceListener('exit', () => {
					aliveAtExit.value = thread.alive
				})
				try {
					const controller = new AbortController()
					const [settled] = await Promise.allSettled([
						new Job(thread, {
							input: -1,
							context: { id: 'j-malformed', signal: controller.signal },
							result: isNumber,
						}).promise,
					])
					return {
						settlement: settled?.status === 'fulfilled' ? 'fulfilled' : 'rejected',
						evicted: !aliveAtExit.value && thread.worker.threadId === -1,
					}
				} finally {
					await thread.worker.terminate()
				}
			},
		),
		await observeJobDispatch(
			'messageerror evicts and terminates thread',
			{ threadState: 'alive', signalState: 'active', inbound: 'messageerror' },
			async () => {
				const thread = await createThread(buildFixtureURL('slow.ts'))
				const aliveAtExit = { value: true }
				thread.worker.prependOnceListener('exit', () => {
					aliveAtExit.value = thread.alive
				})
				try {
					const controller = new AbortController()
					const pending = new Job(thread, {
						input: 5_000,
						context: { id: 'j-msgerr', signal: controller.signal },
						result: isNumber,
					}).promise
					await waitForCondition(
						'job attached messageerror listener',
						() => thread.worker.listenerCount('messageerror') >= 2,
						{ budget: 1000, interval: 5 },
					)
					thread.worker.emit('messageerror', new Error('deserialize-fail'))
					const [settled] = await Promise.allSettled([pending])
					return {
						settlement: settled?.status === 'fulfilled' ? 'fulfilled' : 'rejected',
						evicted: !aliveAtExit.value && thread.worker.threadId === -1,
					}
				} finally {
					await thread.worker.terminate()
				}
			},
		),
		await observeJobDispatch(
			'thread error rejects without terminating thread',
			{ threadState: 'alive', signalState: 'active', inbound: 'thread-error' },
			async () => {
				const thread = await createThread(buildFixtureURL('slow.ts'))
				try {
					const controller = new AbortController()
					const pending = new Job(thread, {
						input: 5_000,
						context: { id: 'j-therr', signal: controller.signal },
						result: isNumber,
					}).promise
					await waitForCondition(
						'job attached error listener',
						() => thread.worker.listenerCount('error') >= 2,
						{ budget: 1000, interval: 5 },
					)
					thread.worker.emit('error', new Error('thread-crash'))
					const [settled] = await Promise.allSettled([pending])
					return {
						settlement: settled?.status === 'fulfilled' ? 'fulfilled' : 'rejected',
						evicted: thread.worker.threadId < 0,
					}
				} finally {
					await thread.worker.terminate()
				}
			},
		),
		await observeJobDispatch(
			'thread exit rejects without main-side eviction',
			{ threadState: 'alive', signalState: 'active', inbound: 'thread-exit' },
			async () => {
				const thread = await createThread(buildFixtureURL('crash.ts'))
				const aliveAtExit = { value: false }
				thread.worker.prependOnceListener('exit', () => {
					aliveAtExit.value = thread.alive
				})
				try {
					const controller = new AbortController()
					const [settled] = await Promise.allSettled([
						new Job(thread, {
							input: -1,
							context: { id: 'j-exit', signal: controller.signal },
							result: isNumber,
						}).promise,
					])
					return {
						settlement: settled?.status === 'fulfilled' ? 'fulfilled' : 'rejected',
						evicted: !aliveAtExit.value,
					}
				} finally {
					await thread.worker.terminate()
				}
			},
		),
	]
}

/** Resolves the repository root from this setup module. */
export const WORKSPACE_ROOT = fileURLToPath(resolveRoot(import.meta))

/** Locates the directory holding tracked TLA-ts concurrency specifications. */
export const TLA_FIXTURES_DIRECTORY = join(WORKSPACE_ROOT, 'tests', 'fixtures', 'tla')

/** Lists the bounded TLA-ts specifications and planted negative controls for `worker`. */
export const TLA_CASES: readonly TLACase[] = Object.freeze([
	Object.freeze({
		name: 'jobGraceDrain',
		subjects: Object.freeze(['src/server/Job.ts', 'src/browser/BrowserJob.ts']),
		deadlock: false,
		invariants: Object.freeze([
			'noDrainAfterValidReply',
			'noTimerArmedWhenSettled',
			'noListenersWhenSettled',
			'noEvictAfterFulfilled',
		]),
		states: 512,
		controls: Object.freeze([
			Object.freeze({
				target: 'noDrainAfterValidReply',
				from: "export function receiveValidReply(): void {\n\tif (state.phase !== 'running') return\n\tstate.phase = 'guarding'\n\tstate.listenersAttached = false\n}",
				to: "export function receiveValidReply(): void {\n\tif (state.phase !== 'running') return\n\tstate.phase = 'guarding'\n}",
			}),
			Object.freeze({
				target: 'noTimerArmedWhenSettled',
				from: "export function graceExpire(): void {\n\tif (state.phase !== 'draining') return\n\tstate.phase = 'settled'\n\tstate.outcome = 'rejected'\n\tstate.listenersAttached = false\n\tstate.timerArmed = false",
				to: "export function graceExpire(): void {\n\tif (state.phase !== 'draining') return\n\tstate.phase = 'settled'\n\tstate.outcome = 'rejected'\n\tstate.listenersAttached = false",
			}),
			Object.freeze({
				target: 'noListenersWhenSettled',
				from: "export function drainReply(): void {\n\tif (state.phase !== 'draining') return\n\tstate.phase = 'settled'\n\tstate.outcome = 'rejected'\n\tstate.listenersAttached = false",
				to: "export function drainReply(): void {\n\tif (state.phase !== 'draining') return\n\tstate.phase = 'settled'\n\tstate.outcome = 'rejected'",
			}),
			Object.freeze({
				target: 'noEvictAfterFulfilled',
				from: "\tstate.outcome = ok === 'pass' ? 'fulfilled' : 'rejected'\n}",
				to: "\tstate.outcome = ok === 'pass' ? 'fulfilled' : 'rejected'\n\tif (ok === 'pass') {\n\t\tstate.threadEvicted = true\n\t}\n}",
			}),
		]),
	}),
	Object.freeze({
		name: 'workerTeardownBarrier',
		subjects: Object.freeze(['src/core/Worker.ts', 'src/server/Thread.ts']),
		deadlock: false,
		invariants: Object.freeze([
			'poolDestroysAfterQueue',
			'emitterDestroysLast',
			'threadDeathIsTerminal',
		]),
		states: 512,
		controls: Object.freeze([
			Object.freeze({
				target: 'poolDestroysAfterQueue',
				from: "export function startDestroy(): void {\n\tif (state.workerPhase !== 'live') return\n\tstate.workerPhase = 'queueDestroying'\n}",
				to: "export function startDestroy(): void {\n\tif (state.workerPhase !== 'live') return\n\tstate.workerPhase = 'poolDestroying'\n}",
			}),
			Object.freeze({
				target: 'emitterDestroysLast',
				from: "export function finishQueueDestroy(): void {\n\tif (state.workerPhase !== 'queueDestroying') return\n\tstate.queueDone = true\n\tstate.workerPhase = 'poolDestroying'\n}",
				to: "export function finishQueueDestroy(): void {\n\tif (state.workerPhase !== 'queueDestroying') return\n\tstate.queueDone = true\n\tstate.emitterDestroyed = true\n\tstate.workerPhase = 'poolDestroying'\n}",
			}),
			Object.freeze({
				target: 'threadDeathIsTerminal',
				from: 'export function threadOnline(): void {\n\tif (!state.threadAlive) return\n}',
				to: 'export function threadOnline(): void {\n\tstate.threadAlive = true\n}',
			}),
		]),
	}),
])
