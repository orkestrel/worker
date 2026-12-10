import { afterEach, describe, expect, it } from 'vitest'
import { ContractError, isNumber, isString } from '@orkestrel/contract'
import { createRecorder, createTeardown, waitForCondition, waitForDelay } from '@orkestrel/test'
import {
	BrowserJob,
	BrowserThread,
	createBrowserThread,
	createWebWorker,
	WebWorker,
} from '@src/browser'
import {
	buildBrowserFixtureURL,
	isArrayBufferPayload,
	isTransferReply,
} from '../../setupBrowser.js'

const teardown = createTeardown()

describe('browser factories', () => {
	afterEach(() => teardown.destroy())

	describe('createBrowserThread', () => {
		it('spawns a live module Web Worker and terminates cleanly', async () => {
			const thread = await createBrowserThread(buildBrowserFixtureURL('double.ts'), {
				name: 'smoke-thread',
			})
			expect(thread.alive).toBe(true)
			expect(thread.death).toBeUndefined()
			thread.worker.terminate()
		})

		it('spawns a live module Web Worker from a factory function', async () => {
			const thread = await createBrowserThread(
				() => new Worker(buildBrowserFixtureURL('double.ts'), { type: 'module' }),
			)
			expect(thread.alive).toBe(true)
			expect(thread.death).toBeUndefined()
			thread.worker.terminate()
		})
	})

	describe('createWebWorker', () => {
		it('executes jobs through a real module Web Worker and emits queue events', async () => {
			const succeeded = createRecorder<readonly [id: string, value: number]>()
			const worker = createWebWorker({
				script: buildBrowserFixtureURL('double.ts'),
				input: isNumber,
				result: isNumber,
				concurrency: 2,
				on: { success: succeeded.handler },
			})
			teardown.add(() => worker.destroy())

			const results = await Promise.all([worker.enqueue(7), worker.enqueue(21)])
			expect(results).toEqual([14, 42])
			expect(succeeded.calls.length).toBe(2)
		})

		it('transfers ArrayBuffer payloads zero-copy in both directions', async () => {
			const worker = createWebWorker({
				script: buildBrowserFixtureURL('transferEcho.ts'),
				input: isArrayBufferPayload,
				result: isTransferReply,
				transfer: (buffer) => [buffer],
			})
			teardown.add(() => worker.destroy())

			const payload = new Uint8Array([10, 20, 30, 40])
			const buffer = payload.buffer
			const reply = await worker.enqueue(buffer)

			expect(buffer.byteLength).toBe(0)
			expect(reply.sum).toBe(100)
			expect(Array.from(new Uint8Array(reply.buffer))).toEqual([20, 40, 60, 80])
		})

		it('rejects on abort, terminates the in-flight worker, and serves a subsequent job', async () => {
			const worker = createWebWorker({
				script: buildBrowserFixtureURL('slow.ts'),
				input: isNumber,
				result: isNumber,
				concurrency: 1,
			})
			teardown.add(() => worker.destroy())

			const controller = new AbortController()
			const slowJob = worker.enqueue(5_000, { signal: controller.signal })
			controller.abort(new Error('aborted by test'))
			await expect(slowJob).rejects.toThrow('aborted by test')

			await expect(worker.enqueue(5)).resolves.toBe(5)
		})

		it('rejects a reply failing the result guard without poisoning the worker pool', async () => {
			const worker = createWebWorker({
				script: buildBrowserFixtureURL('badResult.ts'),
				input: isNumber,
				result: isNumber,
				concurrency: 1,
			})
			teardown.add(() => worker.destroy())

			await expect(worker.enqueue(3)).rejects.toThrow('reply did not satisfy result guard')
			expect(worker.active).toBe(0)
		})

		it('executes jobs from a bundler-friendly Worker factory script', async () => {
			const worker = createWebWorker({
				script: () => new Worker(buildBrowserFixtureURL('double.ts'), { type: 'module' }),
				input: isNumber,
				result: isNumber,
			})
			teardown.add(() => worker.destroy())

			await expect(worker.enqueue(15)).resolves.toBe(30)
		})

		it('evaluates the result guard exactly once per reply', async () => {
			const seen: unknown[] = []
			const worker = createWebWorker({
				script: buildBrowserFixtureURL('double.ts'),
				input: isNumber,
				result: (value): value is number => {
					seen.push(value)
					return typeof value === 'number'
				},
			})
			teardown.add(() => worker.destroy())

			await expect(worker.enqueue(21)).resolves.toBe(42)
			expect(seen).toEqual([42])
		})

		it('preserves exact non-Error abort reason values on BrowserJob abort', async () => {
			const thread = await createBrowserThread(buildBrowserFixtureURL('slow.ts'))
			teardown.add(() => thread.worker.terminate())

			const stringController = new AbortController()
			const stringJob = new BrowserJob(thread, {
				input: 5_000,
				context: { id: 'abort-string', signal: stringController.signal },
				result: isNumber,
			}).promise
			stringController.abort('custom-reason')
			await expect(stringJob).rejects.toBe('custom-reason')

			const thread2 = await createBrowserThread(buildBrowserFixtureURL('slow.ts'))
			teardown.add(() => thread2.worker.terminate())

			const objectReason = Object.freeze({ code: 'STOP' })
			const objectController = new AbortController()
			const objectJob = new BrowserJob(thread2, {
				input: 5_000,
				context: { id: 'abort-object', signal: objectController.signal },
				result: isNumber,
			}).promise
			objectController.abort(objectReason)
			await expect(objectJob).rejects.toBe(objectReason)
		})
	})

	// The `grace` state × event matrix for one `BrowserJob`: `running` → abort → `draining`, then a
	// matching reply (keep the worker), a worker `error` (terminate), or the expired timer
	// (terminate) settles it. `graceful.ts` answers its abort at once; `stubborn.ts` ignores it.
	describe('cooperative abort grace on a BrowserJob', () => {
		it('rejects with the exact reason and keeps the worker alive when it answers within grace', async () => {
			const thread = await createBrowserThread(buildBrowserFixtureURL('graceful.ts'))
			teardown.add(() => thread.worker.terminate())

			const identity = await new BrowserJob(thread, {
				input: 0,
				context: { id: 'grace-warm', signal: new AbortController().signal },
				result: isString,
			}).promise
			const controller = new AbortController()
			const reason = Object.freeze({ command: 'stop' })
			const pending = new BrowserJob(thread, {
				input: 60_000,
				context: { id: 'grace-reply', signal: controller.signal },
				result: isString,
				grace: 5_000,
			}).promise
			controller.abort(reason)
			await expect(pending).rejects.toBe(reason)
			expect(thread.alive).toBe(true)
			await expect(
				new BrowserJob(thread, {
					input: 0,
					context: { id: 'grace-next', signal: new AbortController().signal },
					result: isString,
				}).promise,
			).resolves.toBe(identity)
		})

		it('terminates the worker with the exact reason when grace expires before a reply', async () => {
			const thread = await createBrowserThread(buildBrowserFixtureURL('stubborn.ts'))
			teardown.add(() => thread.worker.terminate())

			const controller = new AbortController()
			const pending = new BrowserJob(thread, {
				input: 60_000,
				context: { id: 'grace-expire', signal: controller.signal },
				result: isString,
				grace: 50,
			}).promise
			controller.abort('expired')
			await expect(pending).rejects.toBe('expired')
			expect(thread.alive).toBe(false)
		})

		it('terminates the worker with the exact reason when it raises an error while draining', async () => {
			const thread = await createBrowserThread(buildBrowserFixtureURL('stubborn.ts'))
			teardown.add(() => thread.worker.terminate())

			const controller = new AbortController()
			const pending = new BrowserJob(thread, {
				input: -60_000,
				context: { id: 'grace-error', signal: controller.signal },
				result: isString,
				grace: 30_000,
			}).promise
			controller.abort('errored')
			await expect(pending).rejects.toBe('errored')
			expect(thread.alive).toBe(false)
		})

		it('terminates a cooperative worker at once when grace is zero', async () => {
			const thread = await createBrowserThread(buildBrowserFixtureURL('graceful.ts'))
			teardown.add(() => thread.worker.terminate())

			const controller = new AbortController()
			const pending = new BrowserJob(thread, {
				input: 60_000,
				context: { id: 'grace-zero', signal: controller.signal },
				result: isString,
			}).promise
			controller.abort('immediate')
			await expect(pending).rejects.toBe('immediate')
			expect(thread.alive).toBe(false)
		})

		it('rejects an already-aborted dispatch without posting work or terminating the worker', async () => {
			const thread = await createBrowserThread(buildBrowserFixtureURL('graceful.ts'))
			teardown.add(() => thread.worker.terminate())

			const pending = new BrowserJob(thread, {
				input: 60_000,
				context: { id: 'grace-preflight', signal: AbortSignal.abort('preflight') },
				result: isString,
				grace: 5_000,
			}).promise
			await expect(pending).rejects.toBe('preflight')
			expect(thread.alive).toBe(true)
		})
	})

	describe('createWebWorker cooperative abort grace', () => {
		it('serves the next job on the same worker after a signal abort answered within grace', async () => {
			const worker = createWebWorker({
				script: buildBrowserFixtureURL('graceful.ts'),
				input: isNumber,
				result: isString,
				concurrency: 1,
				grace: 5_000,
			})
			teardown.add(() => worker.destroy())

			const leased = await worker.enqueue(0)
			const controller = new AbortController()
			const aborted = worker.enqueue(60_000, { signal: controller.signal })
			await waitForCondition('the long job is in flight', () => worker.active === 1, {
				budget: 5_000,
				interval: 5,
			})
			controller.abort(new Error('aborted'))
			await expect(aborted).rejects.toBeDefined()
			await expect(worker.enqueue(0)).resolves.toBe(leased)
		})

		it('serves the next job on the same worker after a timeout answered within grace', async () => {
			const worker = createWebWorker({
				script: buildBrowserFixtureURL('graceful.ts'),
				input: isNumber,
				result: isString,
				concurrency: 1,
				grace: 5_000,
			})
			teardown.add(() => worker.destroy())

			const leased = await worker.enqueue(0)
			await expect(worker.enqueue(60_000, { timeout: 50 })).rejects.toBeDefined()
			await expect(worker.enqueue(0)).resolves.toBe(leased)
		})

		it('serves the next job on a fresh worker after grace expires on an uncooperative worker', async () => {
			const worker = createWebWorker({
				script: buildBrowserFixtureURL('stubborn.ts'),
				input: isNumber,
				result: isString,
				concurrency: 1,
				grace: 50,
			})
			teardown.add(() => worker.destroy())

			const leased = await worker.enqueue(0)
			await expect(worker.enqueue(60_000, { timeout: 50 })).rejects.toBeDefined()
			const replacement = await worker.enqueue(0)
			expect(replacement).not.toBe(leased)
		})

		it.for([-1, 1.5, Number.NaN, 2_147_483_648])(
			'refuses a grace of %s at construction',
			(grace) => {
				expect(() =>
					createWebWorker({
						script: buildBrowserFixtureURL('double.ts'),
						input: isNumber,
						result: isNumber,
						grace,
					}),
				).toThrow(ContractError)
			},
		)
	})

	describe('browser thread lifecycle', () => {
		it('resolves `ready` with the thread itself', async () => {
			const thread = new BrowserThread(buildBrowserFixtureURL('double.ts'))
			teardown.add(() => thread.destroy())

			await expect(thread.ready).resolves.toBe(thread)
			expect(thread.alive).toBe(true)
		})

		it('destroys the thread: marks it dead, latches `death`, and terminates the worker', async () => {
			const thread = new BrowserThread(buildBrowserFixtureURL('double.ts'))
			await thread.ready

			const replies: unknown[] = []
			thread.worker.addEventListener('message', (event) => replies.push(event.data))

			thread.destroy()
			expect(thread.alive).toBe(false)
			expect(thread.death?.message).toBe('web worker terminated')

			// A terminated worker answers nothing: the run posted after `destroy` gets no reply.
			thread.worker.postMessage({
				id: 'after-destroy',
				job: 'after-destroy',
				command: 'run',
				input: 21,
			})
			await waitForDelay(150)
			expect(replies).toEqual([])
		})

		it('evicts the thread without latching `death`', async () => {
			const thread = new BrowserThread(buildBrowserFixtureURL('double.ts'))
			teardown.add(() => thread.destroy())

			thread.evict()
			expect(thread.alive).toBe(false)
			expect(thread.death).toBeUndefined()
		})
	})

	describe('browser job option resolution', () => {
		it('carries an `undefined` input through to the worker', async () => {
			const thread = await createBrowserThread(buildBrowserFixtureURL('reportInput.ts'))
			teardown.add(() => thread.worker.terminate())

			const reply = await new BrowserJob(thread, {
				input: undefined,
				context: { id: 'undefined-input', signal: new AbortController().signal },
				result: isString,
			}).promise
			expect(reply).toBe('undefined')
		})

		it.for([
			['an array bag', []],
			['a missing context', { input: 1, result: isNumber }],
			['a context without a signal', { input: 1, context: { id: 'a' }, result: isNumber }],
			['a missing result', { input: 1, context: { id: 'a', signal: AbortSignal.abort() } }],
			[
				'a result that is not a function',
				{ context: { id: 'a', signal: AbortSignal.abort() }, result: 1 },
			],
			[
				'a transfer that is not a list of objects',
				{
					context: { id: 'a', signal: AbortSignal.abort() },
					result: isNumber,
					transfer: ['buffer'],
				},
			],
			[
				'an undeclared key',
				{ context: { id: 'a', signal: AbortSignal.abort() }, result: isNumber, extra: true },
			],
		])('refuses %s with a ContractError', async ([, bag]) => {
			const thread = await createBrowserThread(buildBrowserFixtureURL('double.ts'))
			teardown.add(() => thread.worker.terminate())

			expect(() => Reflect.construct(BrowserJob, [thread, bag])).toThrow(ContractError)
		})

		it('refuses a grace outside the safe-integer range with a ContractError', async () => {
			const thread = await createBrowserThread(buildBrowserFixtureURL('double.ts'))
			teardown.add(() => thread.worker.terminate())

			expect(
				() =>
					new BrowserJob(thread, {
						input: 1,
						context: { id: 'grace', signal: new AbortController().signal },
						result: isNumber,
						grace: -1,
					}),
			).toThrow(ContractError)
		})
	})

	describe('browser thread option resolution', () => {
		it.for([
			['an array bag', []],
			['a null bag', null],
			['a string bag', 'worker'],
			['a name that is not a string', { name: 1 }],
			['an undeclared key', { name: 'worker', extra: true }],
		])('refuses %s with a ContractError', ([, bag]) => {
			expect(() =>
				Reflect.construct(BrowserThread, [buildBrowserFixtureURL('double.ts'), bag]),
			).toThrow(ContractError)
		})

		it('accepts a string name and an absent bag', async () => {
			const named = new BrowserThread(buildBrowserFixtureURL('double.ts'), { name: 'doubler' })
			const bare = new BrowserThread(buildBrowserFixtureURL('double.ts'))
			teardown.add(() => named.destroy())
			teardown.add(() => bare.destroy())

			await expect(named.ready).resolves.toBe(named)
			await expect(bare.ready).resolves.toBe(bare)
		})
	})

	describe('web worker option resolution', () => {
		const guards = { input: isNumber, result: isNumber }

		it.for([
			['an array bag', []],
			['a missing script', { ...guards }],
			['a script that is not a string, URL, or factory', { ...guards, script: 1 }],
			['an input that is not a function', { script: 'worker.js', input: 1, result: isNumber }],
			['a result that is not a function', { script: 'worker.js', input: isNumber, result: 1 }],
			['a transfer that is not a function', { ...guards, script: 'worker.js', transfer: [] }],
			['an undeclared key', { ...guards, script: 'worker.js', extra: true }],
		])('refuses %s with a ContractError', ([, bag]) => {
			expect(() => Reflect.construct(WebWorker, [bag])).toThrow(ContractError)
		})

		it('builds a queue from a valid bag', async () => {
			const entity = new WebWorker({
				script: buildBrowserFixtureURL('double.ts'),
				input: isNumber,
				result: isNumber,
				grace: 0,
			})
			const queue = entity.build()
			teardown.add(() => queue.destroy())

			await expect(queue.enqueue(4)).resolves.toBe(8)
		})
	})
})
