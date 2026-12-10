import { afterEach, describe, expect, it } from 'vitest'
import { ContractError } from '@orkestrel/contract'
import { Thread } from '@src/server'
import { createTeardown } from '@orkestrel/test'
import { buildFixtureURL, postRun, ThreadReply } from '../../setupServer.js'

// src/server/Thread.ts — a `Thread` over a REAL worker thread (no mocking; the node
// `src:server` project): readiness, `workerData` cloning, and option refusals.

// Track every worker so it is destroyed even when an assertion throws.
const teardown = createTeardown()
describe('Thread', () => {
	afterEach(() => teardown.destroy())

	describe('thread option resolution and readiness', () => {
		it('resolves `ready` with the thread itself once it is online', async () => {
			const thread = new Thread(buildFixtureURL('double.ts'))
			try {
				await expect(thread.ready).resolves.toBe(thread)
				expect(thread.alive).toBe(true)
			} finally {
				await thread.worker.terminate()
			}
		})

		it('clones `workerData` from the options bag to the thread', async () => {
			const thread = new Thread(buildFixtureURL('echo-data.ts'), { workerData: { token: 'bag' } })
			try {
				await thread.ready
				const reply = new ThreadReply(thread.worker, 'bag-1').promise
				postRun(thread.worker, 'bag-1', 'bag-1', 0)
				expect(await reply).toEqual({ id: 'bag-1', ok: true, value: { token: 'bag' } })
			} finally {
				await thread.worker.terminate()
			}
		})

		it('accepts a bag whose `workerData` is `undefined`', async () => {
			const thread = new Thread(buildFixtureURL('double.ts'), { workerData: undefined })
			try {
				await expect(thread.ready).resolves.toBe(thread)
			} finally {
				await thread.worker.terminate()
			}
		})

		it.for([
			['an array bag', []],
			['a null bag', null],
			['a string bag', 'workerData'],
			['an undeclared key', { workerData: 1, extra: true }],
		])('refuses %s with a ContractError', ([, bag]) => {
			expect(() => Reflect.construct(Thread, [buildFixtureURL('double.ts'), bag])).toThrow(
				ContractError,
			)
		})
	})
})
