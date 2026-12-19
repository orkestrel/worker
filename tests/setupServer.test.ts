import type { NodeWorkerOptions } from '@src/server'
import { describe, expect, it } from 'vitest'
import { existsSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { Worker as ThreadWorker } from 'node:worker_threads'
import { createInMemoryQueueStore } from '@orkestrel/queue'
import { isNumber, numberShape } from '@orkestrel/contract'
import { createRecorder, createTeardown } from '@orkestrel/test'
import {
	buildFixtureURL,
	buildJobMatrixCases,
	createThreadScenarioContext,
	createThrowingSuccess,
	createWorkerScenarioContext,
	isEven,
	isThrowingInput,
	isThrowingResult,
	isWorkerNumberArray,
	isWorkerPayload,
	JOB_INBOUND_EVENTS,
	JOB_SIGNAL_STATES,
	JOB_SPOKEN_PATTERNS,
	JOB_THREAD_STATES,
	NodeWorkerOptionsProbe,
	observeJobDispatch,
	postRun,
	spawnFixtureThread,
	tempDatabasePath,
	THREAD_LIFECYCLE_EVENTS,
	THREAD_LIFECYCLE_STATES,
	THREAD_SCENARIOS,
	THREAD_SPOKEN_PATTERNS,
	TLA_CASES,
	TLA_FIXTURES_DIRECTORY,
	ThreadReply,
	trackFixtureThread,
	trackNodeWorker,
	WORKER_LIFECYCLE_EVENTS,
	WORKER_LIFECYCLE_STATES,
	WORKER_SCENARIOS,
	WORKER_SPOKEN_PATTERNS,
} from './setupServer.js'

// tests/setupServer.ts — the node-only setup layer loaded after `setup.ts` for `src:server`
// (and any environment stacking on it). Drives real Node resources throughout: a real worker
// thread over the existing `tests/src/server/fixtures/` scripts for `postRun`/`ThreadReply`,
// a real on-disk file for `buildFixtureURL`, and a real scratch directory for
// `tempDatabasePath`. `NodeWorkerOptionsProbe`'s getter-recording/`replace` contract is
// hermetic and needs no real worker, mirroring `PoolOptionsProbe`'s proof in
// `tests/setup.test.ts`.

describe('postRun / ThreadReply', () => {
	it('posts a run envelope a real worker thread replies to, resolving a frozen copy keyed by id', async () => {
		const thread = new ThreadWorker(buildFixtureURL('double.ts'))
		try {
			const pending = new ThreadReply(thread, 'job-1').promise
			postRun(thread, 'job-1', 'job-1', 21)
			const reply = await pending
			expect(reply).toEqual({ id: 'job-1', ok: true, value: 42 })
			expect(Object.isFrozen(reply)).toBe(true)

			// Control: the assertion catches a broken envelope — a wrong id/value pair fails.
			expect(reply).not.toEqual({ id: 'job-1', ok: true, value: 43 })
		} finally {
			await thread.terminate()
		}
	})

	it('rejects when the worker thread exits before it replies to the pending id', async () => {
		const thread = new ThreadWorker(buildFixtureURL('crash.ts'))
		try {
			const pending = new ThreadReply(thread, 'job-crash').promise
			postRun(thread, 'job-crash', 'job-crash', -1)
			await expect(pending).rejects.toThrow(/exited before replying/)
		} finally {
			await thread.terminate()
		}
	})
})

describe('buildFixtureURL', () => {
	it('resolves a real worker fixture under the workspace tests directory', () => {
		const url = buildFixtureURL('double.ts')
		expect(url.href.endsWith('tests/src/server/fixtures/double.ts')).toBe(true)
		expect(existsSync(fileURLToPath(url))).toBe(true)

		// Control: the existence assertion is not vacuous — a name with no fixture behind it
		// resolves into the same directory and is absent on disk.
		expect(existsSync(fileURLToPath(buildFixtureURL('does-not-exist.ts')))).toBe(false)
	})
})

describe('tempDatabasePath', () => {
	it('allocates a real on-disk path under an owned scratch directory its scratch removes', () => {
		const { path, scratch } = tempDatabasePath()
		expect(path.endsWith('store.json')).toBe(true)
		expect(existsSync(path)).toBe(false)
		expect(existsSync(scratch.path)).toBe(true)

		scratch.destroy()
		expect(existsSync(scratch.path)).toBe(false)

		// Control: the returned scratch owns a real directory rather than a no-op disposer — a
		// second destroy over the same removed directory still settles without throwing.
		expect(() => scratch.destroy()).not.toThrow()
	})
})

describe('NodeWorkerOptionsProbe', () => {
	it('records each getter access once, in property order, and returns the configured value', () => {
		const reads = createRecorder<readonly [property: keyof NodeWorkerOptions<number, number>]>()
		const script = buildFixtureURL('double.ts')
		const on = {}
		const errors = createRecorder<readonly [unknown]>()
		const probe = new NodeWorkerOptionsProbe<number, number>(
			{
				on,
				error: errors.handler,
				script,
				input: isNumber,
				result: isNumber,
				workerData: { token: 'a' },
				concurrency: 1,
				retries: 0,
				timeout: 5_000,
				grace: 250,
				store: createInMemoryQueueStore(numberShape()),
			},
			reads,
		)

		expect(probe.on).toBe(on)
		expect(probe.error).toBe(errors.handler)
		expect(probe.script).toBe(script)
		expect(probe.input).toBe(isNumber)
		expect(probe.result).toBe(isNumber)
		expect(probe.workerData).toEqual({ token: 'a' })
		expect(probe.concurrency).toBe(1)
		expect(probe.retries).toBe(0)
		expect(probe.timeout).toBe(5_000)
		expect(probe.grace).toBe(250)
		expect(probe.store).toBeDefined()
		expect(reads.calls.map(([property]) => property)).toEqual([
			'on',
			'error',
			'script',
			'input',
			'result',
			'workerData',
			'concurrency',
			'retries',
			'timeout',
			'grace',
			'store',
		])
	})

	it('swaps the values every subsequent getter read returns on replace', () => {
		const reads = createRecorder<readonly [property: keyof NodeWorkerOptions<number, number>]>()
		const errors = createRecorder<readonly [unknown]>()
		const probe = new NodeWorkerOptionsProbe<number, number>(
			{
				on: {},
				error: errors.handler,
				script: buildFixtureURL('double.ts'),
				input: isNumber,
				result: isNumber,
				workerData: undefined,
				concurrency: 1,
				retries: 0,
				timeout: 1,
				grace: 0,
				store: createInMemoryQueueStore(numberShape()),
			},
			reads,
		)
		const laterScript = buildFixtureURL('echo-data.ts')
		probe.replace({
			on: {},
			error: errors.handler,
			script: laterScript,
			input: isNumber,
			result: isNumber,
			workerData: { token: 'b' },
			concurrency: 2,
			retries: 1,
			timeout: 2,
			grace: 1,
			store: createInMemoryQueueStore(numberShape()),
		})

		expect(probe.script).toBe(laterScript)
		expect(probe.concurrency).toBe(2)
	})
})

describe('createThrowingSuccess', () => {
	it('resolves the id and result before throwing listener-boom', () => {
		const recorded = createRecorder<readonly [readonly [string, number]]>()
		const handler = createThrowingSuccess((pair) => recorded.handler(pair))
		expect(() => handler('job-1', 42)).toThrow('listener-boom')
		expect(recorded.calls).toEqual([[['job-1', 42]]])
	})
})

describe('server guard fixtures', () => {
	it('narrows even numbers, worker payloads, and throws on trigger values', () => {
		expect(isEven(2)).toBe(true)
		expect(isEven(3)).toBe(false)
		expect(isEven('2')).toBe(false)

		expect(isThrowingInput(2)).toBe(true)
		expect(() => isThrowingInput(1)).toThrow('input-guard-boom')

		expect(isThrowingResult(1)).toBe(true)
		expect(() => isThrowingResult(2)).toThrow('result-guard-boom')

		expect(isWorkerPayload({ token: 'abc' })).toBe(true)
		expect(isWorkerPayload({ token: 123 })).toBe(false)
		expect(isWorkerPayload(null)).toBe(false)

		expect(isWorkerNumberArray([1, 2, 3])).toBe(true)
		expect(isWorkerNumberArray([1, '2'])).toBe(false)
	})
})

describe('server teardown trackers', () => {
	it('registers NodeWorker disposal and real thread termination with teardown', async () => {
		const teardown = createTeardown()
		const disposed = createRecorder<[]>()
		trackNodeWorker(teardown, {
			destroy: async () => {
				disposed.handler()
			},
		})
		const manualThread = new ThreadWorker(buildFixtureURL('double.ts'))
		expect(trackFixtureThread(teardown, manualThread)).toBe(manualThread)
		const spawned = spawnFixtureThread(teardown, 'double.ts')
		expect(spawned).toBeInstanceOf(ThreadWorker)
		await teardown.destroy()
		expect(disposed.count).toBe(1)
		expect(manualThread.threadId).toBe(-1)
		expect(spawned.threadId).toBe(-1)
	})
})

describe('matrix scenario and case helpers', () => {
	it('creates isolated worker and thread scenario contexts', async () => {
		const workerContext = createWorkerScenarioContext()
		expect(workerContext.readOutcome()).toBe('none')
		workerContext.recordOutcome('accepted')
		expect(workerContext.readOutcome()).toBe('accepted')
		await workerContext.worker.destroy()

		const threadContext = createThreadScenarioContext()
		expect(threadContext.current()).toBeUndefined()
		expect(threadContext.readReadiness()).toBe('pending')
		threadContext.recordReadiness('resolved')
		expect(threadContext.readReadiness()).toBe('resolved')
		await threadContext.cleanup()
	})

	it('observes individual Job dispatches and builds the complete Job case table', async () => {
		const single = await observeJobDispatch(
			'probe',
			{ threadState: 'alive', signalState: 'active', inbound: 'ok-valid' },
			async () => ({ settlement: 'fulfilled', evicted: false }),
		)
		expect(single.observed).toEqual({ settlement: 'fulfilled', threadEvicted: 'no' })

		const cases = await buildJobMatrixCases()
		expect(cases.length).toBeGreaterThanOrEqual(9)
		expect(new Set(cases.map((entry) => entry.observed.settlement))).toEqual(
			new Set(['fulfilled', 'rejected']),
		)
		expect(new Set(cases.map((entry) => entry.observed.threadEvicted))).toEqual(
			new Set(['yes', 'no']),
		)
	})

	it('exposes frozen matrix domain catalogs, spoken pattern lists, and scenarios', () => {
		expect(Object.isFrozen(WORKER_LIFECYCLE_STATES)).toBe(true)
		expect(Object.isFrozen(WORKER_LIFECYCLE_EVENTS)).toBe(true)
		expect(Object.isFrozen(THREAD_LIFECYCLE_STATES)).toBe(true)
		expect(Object.isFrozen(THREAD_LIFECYCLE_EVENTS)).toBe(true)
		expect(Object.isFrozen(JOB_THREAD_STATES)).toBe(true)
		expect(Object.isFrozen(JOB_SIGNAL_STATES)).toBe(true)
		expect(Object.isFrozen(JOB_INBOUND_EVENTS)).toBe(true)
		expect(Object.isFrozen(WORKER_SPOKEN_PATTERNS)).toBe(true)
		expect(Object.isFrozen(THREAD_SPOKEN_PATTERNS)).toBe(true)
		expect(Object.isFrozen(JOB_SPOKEN_PATTERNS)).toBe(true)
		expect(Object.isFrozen(WORKER_SCENARIOS)).toBe(true)
		expect(Object.isFrozen(THREAD_SCENARIOS)).toBe(true)
		expect(WORKER_SCENARIOS.length).toBeGreaterThan(0)
		expect(THREAD_SCENARIOS.length).toBeGreaterThan(0)
		expect(existsSync(TLA_FIXTURES_DIRECTORY)).toBe(true)
		expect(TLA_CASES).toHaveLength(2)
		expect(TLA_CASES.every((entry) => entry.controls.length > 0)).toBe(true)
	})
})
