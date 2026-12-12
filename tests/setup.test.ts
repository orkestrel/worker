import type { WorkerPoolOptions } from './setup.js'
import { describe, expect, it } from 'vitest'
import { createRecorder, createTeardown, waitForAbort } from '@orkestrel/test'
import { Worker } from '@src/core'
import {
	buildGatedWorkerOptions,
	buildHostilePoolOptions,
	buildPoolProbeValues,
	buildVolatilePool,
	buildVolatileWorkerOptions,
	buildWorkerOptions,
	PoolOptionsProbe,
	TestQueueStore,
	trackWorker,
	WORKER_EVENTS,
	WorkerActivity,
	WorkerOptionReads,
	WorkerValue,
} from './setup.js'

// tests/setup.ts — the environment-agnostic base setup. Proves the two exports the
// `src:core` (and every environment layered on top of it) suites rely on: `TestQueueStore`'s
// protocol-faithful hook/state contract, and `PoolOptionsProbe`'s getter-recording/`replace`
// contract. Behavior only this workspace can assert; production Queue/Pool behavior is proven
// by their own packages, never re-proven here.

describe('TestQueueStore', () => {
	it('records a saved entry, invokes its hook once, and defaults to no hooks', async () => {
		const calls: string[] = []
		const store = new TestQueueStore<string>({
			save: (entry) => {
				calls.push(`hook:${entry.id}`)
			},
		})
		await store.save({ id: 'a', input: 'x', attempts: 0 })
		expect(calls).toEqual(['hook:a'])
		expect(await store.load()).toEqual([{ id: 'a', input: 'x', attempts: 0 }])

		// Control: a store built with no hooks object at all still saves without throwing —
		// each hook call is optional-chained, not required.
		const hookless = new TestQueueStore<number>()
		await hookless.save({ id: 'b', input: 1, attempts: 0 })
		expect(await hookless.load()).toEqual([{ id: 'b', input: 1, attempts: 0 }])
	})

	it('invokes remove/clear hooks and mutates the in-memory record to match', async () => {
		const calls: string[] = []
		const store = new TestQueueStore<string>({
			remove: (id) => {
				calls.push(`remove:${id}`)
			},
			clear: () => {
				calls.push('clear')
			},
		})
		await store.save({ id: 'a', input: 'x', attempts: 0 })
		await store.save({ id: 'b', input: 'y', attempts: 0 })

		await store.remove('a')
		expect(await store.load()).toEqual([{ id: 'b', input: 'y', attempts: 0 }])

		await store.clear()
		expect(await store.load()).toEqual([])
		expect(calls).toEqual(['remove:a', 'clear'])
	})
})

describe('PoolOptionsProbe', () => {
	it('records each getter access once, in property order, and returns the configured value', () => {
		const reads = createRecorder<readonly [property: keyof WorkerPoolOptions<number>]>()
		const values = buildPoolProbeValues()
		const { create, destroy, validate, on, error } = values
		const probe = new PoolOptionsProbe<number>(values, reads)

		expect(probe.max).toBe(3)
		expect(probe.min).toBe(3)
		expect(probe.restarts).toBe(2)
		expect(probe.watch).toBeTypeOf('function')
		expect(probe.on).toBe(on)
		expect(probe.error).toBe(error)
		expect(probe.create).toBe(create)
		expect(probe.destroy).toBe(destroy)
		expect(probe.validate).toBe(validate)
		expect(reads.calls).toEqual([
			['max'],
			['min'],
			['restarts'],
			['watch'],
			['on'],
			['error'],
			['create'],
			['destroy'],
			['validate'],
		])
	})

	it('swaps the values every subsequent getter read returns on replace', () => {
		const reads = createRecorder<readonly [property: keyof WorkerPoolOptions<number>]>()
		const probe = new PoolOptionsProbe<number>(
			{
				max: 1,
				min: 1,
				restarts: 0,
				watch: (_value, signal) => waitForAbort(signal),
				on: {},
				error: (): void => undefined,
				create: (): number => 0,
				destroy: (): void => undefined,
				validate: (): boolean => true,
			},
			reads,
		)
		probe.replace({
			max: 9,
			min: 9,
			restarts: 4,
			watch: (_value, signal) => waitForAbort(signal),
			on: {},
			error: (): void => undefined,
			create: (): number => 0,
			destroy: (): void => undefined,
			validate: (): boolean => false,
		})

		expect(probe.max).toBe(9)
		expect(probe.min).toBe(9)
		expect(probe.restarts).toBe(4)
		expect(probe.validate(0)).toBe(false)
	})
})

describe('WorkerValue', () => {
	it('holds and updates mutable fixture state', () => {
		const cell = new WorkerValue(1)
		expect(cell.value).toBe(1)
		cell.value = 2
		expect(cell.value).toBe(2)
	})
})

describe('WorkerActivity', () => {
	it('records simultaneous entries and retains peak concurrency', () => {
		const activity = new WorkerActivity()
		expect(activity.peak).toBe(0)
		activity.enter()
		activity.enter()
		activity.leave()
		activity.enter()
		expect(activity.peak).toBe(2)
		activity.leave()
		activity.leave()
		expect(activity.peak).toBe(2)
	})
})

describe('trackWorker', () => {
	it('registers worker disposal on teardown and skips already-destroyed workers', async () => {
		const teardown = createTeardown()
		const destroyed = createRecorder<[]>()
		const live = trackWorker(teardown, {
			emitter: { destroyed: false },
			destroy: async () => {
				destroyed.handler()
			},
		})
		const dead = trackWorker(teardown, {
			emitter: { destroyed: true },
			destroy: async () => {
				destroyed.handler()
			},
		})
		expect(live.emitter.destroyed).toBe(false)
		expect(dead.emitter.destroyed).toBe(true)
		await teardown.destroy()
		expect(destroyed.count).toBe(1)
	})
})

describe('option fixture builders', () => {
	it('builds inert worker options and hostile pool getters', async () => {
		const options = buildWorkerOptions()
		expect(options.pool.create()).toBe(0)
		expect(
			options.handler(undefined, 0, { id: 'j', attempt: 1, signal: new AbortController().signal }),
		).toBeUndefined()

		const reads = createRecorder<[]>()
		const error = new Error('pool-boom')
		const hostile = buildHostilePoolOptions(reads, error)
		expect(hostile.concurrency).toBe(0)
		expect(() => hostile.pool).toThrow(error)
		expect(reads.count).toBe(1)
	})

	it('builds gated worker options that await first or second gates by input', async () => {
		const first = Promise.withResolvers<void>()
		const second = Promise.withResolvers<void>()
		const worker = new Worker(
			buildGatedWorkerOptions({ create: () => 0 }, first.promise, second.promise),
		)
		try {
			first.resolve()
			second.resolve()
			await expect(worker.enqueue(1)).resolves.toBe(1)
			await expect(worker.enqueue(2)).resolves.toBe(2)
		} finally {
			await worker.destroy()
		}
	})

	it('builds volatile pool options that flip max after the first read', () => {
		const reads = createRecorder<[string]>()
		const pool = buildVolatilePool(() => 1, reads)
		expect(pool.max).toBe(1)
		expect(pool.max).toBe(0)
		expect(reads.calls).toEqual([['max'], ['max']])
	})
})

describe('WorkerOptionReads and buildVolatileWorkerOptions', () => {
	it('returns true only on the first read per option name and switches getters afterward', () => {
		const reads = createRecorder<[string]>()
		const tracker = new WorkerOptionReads(reads)
		expect(tracker.read('concurrency')).toBe(true)
		expect(tracker.read('concurrency')).toBe(false)
		expect(tracker.read('timeout')).toBe(true)
		expect(reads.calls).toEqual([['concurrency'], ['concurrency'], ['timeout']])

		const getterReads = createRecorder<[string]>()
		const volatile = buildVolatileWorkerOptions(
			{
				concurrency: 1,
				handler: (x: number) => x,
				on: {},
				error: () => {},
				retries: 0,
				timeout: 100,
				store: new TestQueueStore<number>(),
				pool: { create: () => 0 },
			},
			{
				concurrency: 9,
				handler: (x: number) => x + 1,
				on: {},
				error: () => {},
				retries: 5,
				timeout: 999,
				store: new TestQueueStore<number>(),
				pool: { create: () => 1 },
			},
			getterReads,
		)
		expect(volatile.concurrency).toBe(1)
		expect(volatile.concurrency).toBe(9)
		expect(volatile.retries).toBe(0)
		expect(volatile.retries).toBe(5)
		expect(volatile.timeout).toBe(100)
		expect(volatile.timeout).toBe(999)
		expect(WORKER_EVENTS).toEqual([
			'enqueue',
			'start',
			'retry',
			'success',
			'failure',
			'abort',
			'drain',
		])
	})
})
