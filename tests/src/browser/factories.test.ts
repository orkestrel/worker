import { afterEach, describe, expect, it } from 'vitest'
import { isNumber } from '@orkestrel/contract'
import { createRecorder, createTeardown } from '@orkestrel/test'
import { createBrowserThread, createWebWorker, BrowserJob } from '@src/browser'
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
			controller.abort(new Error('cancelled by test'))
			await expect(slowJob).rejects.toThrow('cancelled by test')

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

		it('preserves exact non-Error abort reason values on BrowserJob cancellation', async () => {
			const thread = await createBrowserThread(buildBrowserFixtureURL('slow.ts'))
			teardown.add(() => thread.worker.terminate())

			const stringController = new AbortController()
			const stringJob = new BrowserJob(
				thread,
				5_000,
				{ id: 'abort-string', signal: stringController.signal },
				isNumber,
			).promise
			stringController.abort('custom-reason')
			await expect(stringJob).rejects.toBe('custom-reason')

			const thread2 = await createBrowserThread(buildBrowserFixtureURL('slow.ts'))
			teardown.add(() => thread2.worker.terminate())

			const objectReason = Object.freeze({ code: 'STOP' })
			const objectController = new AbortController()
			const objectJob = new BrowserJob(
				thread2,
				5_000,
				{ id: 'abort-object', signal: objectController.signal },
				isNumber,
			).promise
			objectController.abort(objectReason)
			await expect(objectJob).rejects.toBe(objectReason)
		})
	})
})
