import { afterEach, describe, expect, it } from 'vitest'
import { ContractError, isNumber, isString } from '@orkestrel/contract'
import { isQueueTimeout } from '@orkestrel/queue'
import { createNodeWorker, createThread, Job } from '@src/server'
import { GRACE_LIMIT } from '@src/core'
import { createTeardown } from '@orkestrel/test'
import { buildFixtureURL, trackNodeWorker } from '../../setupServer.js'

// src/server/Job.ts — one `Job` dispatched onto a REAL worker thread (no mocking; the node
// `src:server` project): latched death, exact terminal causes, the cooperative `grace` abort
// matrix, thread liveness ownership, the `messageerror` listener lifecycle, stray-message
// filtering, and option resolution. Fixtures are raw `.ts` loaded by Node's type-stripping and
// resolve through the shared `buildFixtureURL` helper.

// Track every worker so it is destroyed even when an assertion throws.
const teardown = createTeardown()
describe('Job', () => {
	afterEach(() => teardown.destroy())

	describe('job latched-death path (post-death dispatch settles immediately)', () => {
		it('rejects a dispatch onto a thread that already died, from the latched death', async () => {
			const thread = await createThread(buildFixtureURL('double.ts'))
			await thread.worker.terminate()
			expect(thread.alive).toBe(false)
			expect(thread.death).toBeDefined()
			const controller = new AbortController()
			const pending = new Job(thread, {
				input: 1,
				context: { id: 'post-death', signal: controller.signal },
				result: isNumber,
			}).promise
			await expect(pending).rejects.toBe(thread.death)
		})
	})

	describe('job exact terminal causes', () => {
		it('rejects with the exact caller abort reason object', async () => {
			const thread = await createThread(buildFixtureURL('slow.ts'))
			try {
				const controller = new AbortController()
				const reason = Object.freeze({ command: 'stop', source: 'caller' })
				const pending = new Job(thread, {
					input: 5_000,
					context: { id: 'exact-abort', signal: controller.signal },
					result: isNumber,
				}).promise
				controller.abort(reason)
				await expect(pending).rejects.toBe(reason)
			} finally {
				await thread.worker.terminate()
			}
		})

		it('rejects a code-1 crash with the exact latched thread death', async () => {
			const thread = await createThread(buildFixtureURL('crash.ts'))
			try {
				const controller = new AbortController()
				const pending = new Job(thread, {
					input: -1,
					context: { id: 'exact-crash', signal: controller.signal },
					result: isNumber,
				}).promise
				const [settlement] = await Promise.allSettled([pending])
				const failure = settlement?.status === 'rejected' ? settlement.reason : undefined
				expect(failure).toBe(thread.death)
				expect(thread.death?.message).toBe('worker thread exited (code 1)')
			} finally {
				await thread.worker.terminate()
			}
		})
	})

	// The `grace` state × event matrix for one `Job`: `running` → abort → `draining`, then a
	// matching reply (keep the thread), a thread `exit` (terminate), or the expired timer
	// (terminate) settles it. `graceful.ts` answers its abort at once; `identify.ts` spins and
	// cannot read the abort until its loop ends.
	describe('job cooperative abort grace', () => {
		it('rejects with the exact reason and keeps the thread alive when it answers within grace', async () => {
			const thread = await createThread(buildFixtureURL('graceful.ts'))
			try {
				const controller = new AbortController()
				const reason = Object.freeze({ command: 'stop' })
				const pending = new Job(thread, {
					input: 60_000,
					context: { id: 'grace-reply', signal: controller.signal },
					result: isNumber,
					grace: 5_000,
				}).promise
				controller.abort(reason)
				await expect(pending).rejects.toBe(reason)
				expect(thread.alive).toBe(true)
				const next = new Job(thread, {
					input: 0,
					context: { id: 'grace-next', signal: new AbortController().signal },
					result: isNumber,
					grace: 5_000,
				}).promise
				await expect(next).resolves.toBe(thread.worker.threadId)
			} finally {
				await thread.worker.terminate()
			}
		})

		it('terminates the thread with the exact reason when grace expires before a reply', async () => {
			const thread = await createThread(buildFixtureURL('identify.ts'))
			try {
				const controller = new AbortController()
				const started = performance.now()
				const pending = new Job(thread, {
					input: 3_000,
					context: { id: 'grace-expire', signal: controller.signal },
					result: isNumber,
					grace: 50,
				}).promise
				controller.abort('expired')
				await expect(pending).rejects.toBe('expired')
				expect(performance.now() - started).toBeLessThan(2_000)
				expect(thread.alive).toBe(false)
			} finally {
				await thread.worker.terminate()
			}
		})

		it('terminates the thread with the exact reason when it exits while draining', async () => {
			const thread = await createThread(buildFixtureURL('graceful.ts'))
			try {
				const controller = new AbortController()
				const pending = new Job(thread, {
					input: -60_000,
					context: { id: 'grace-exit', signal: controller.signal },
					result: isNumber,
					grace: 30_000,
				}).promise
				controller.abort('exited')
				await expect(pending).rejects.toBe('exited')
				expect(thread.alive).toBe(false)
			} finally {
				await thread.worker.terminate()
			}
		})

		it('terminates a cooperative thread at once when grace is zero', async () => {
			const thread = await createThread(buildFixtureURL('graceful.ts'))
			try {
				const controller = new AbortController()
				const pending = new Job(thread, {
					input: 60_000,
					context: { id: 'grace-zero', signal: controller.signal },
					result: isNumber,
				}).promise
				controller.abort('immediate')
				await expect(pending).rejects.toBe('immediate')
				expect(thread.alive).toBe(false)
			} finally {
				await thread.worker.terminate()
			}
		})

		it('rejects an already-aborted dispatch without posting work or terminating the thread', async () => {
			const thread = await createThread(buildFixtureURL('graceful.ts'))
			try {
				const pending = new Job(thread, {
					input: 60_000,
					context: { id: 'grace-preflight', signal: AbortSignal.abort('preflight') },
					result: isNumber,
					grace: 5_000,
				}).promise
				await expect(pending).rejects.toBe('preflight')
				expect(thread.alive).toBe(true)
				const next = new Job(thread, {
					input: 0,
					context: { id: 'grace-after-preflight', signal: new AbortController().signal },
					result: isNumber,
				}).promise
				await expect(next).resolves.toBe(thread.worker.threadId)
			} finally {
				await thread.worker.terminate()
			}
		})

		it('fulfills and keeps the thread alive when the result guard aborts the signal during a grace window', async () => {
			const thread = await createThread(buildFixtureURL('double.ts'))
			try {
				const controller = new AbortController()
				const started = performance.now()
				const pending = new Job(thread, {
					input: 21,
					context: { id: 'grace-result-abort', signal: controller.signal },
					result: (value): value is number => {
						controller.abort('late-abort')
						return isNumber(value)
					},
					grace: 500,
				}).promise
				await expect(pending).resolves.toBe(42)
				expect(performance.now() - started).toBeLessThan(400)
				expect(thread.alive).toBe(true)
			} finally {
				await thread.worker.terminate()
			}
		})
	})

	describe('consumer-supplied NodeThread liveness', () => {
		it('rejects the aborted job and terminates the supplied worker, leaving `alive` untouched', async () => {
			// A foreign `NodeThread`: a real `ThreadWorker` this package did not produce, wrapped in a
			// plain object satisfying the published interface. The documented obligation on
			// `NodeThread` is that eviction reaches `alive` only for a thread this package produced,
			// so this proves the abort still rejects the job and terminates the supplied worker while
			// the implementer's own `alive` stays exactly as the implementer reports it.
			const spawned = await createThread(buildFixtureURL('slow.ts'))
			const foreign = { worker: spawned.worker, alive: true, death: undefined }
			try {
				const controller = new AbortController()
				const reason = Object.freeze({ command: 'stop', source: 'foreign' })
				const pending = new Job(foreign, {
					input: 5_000,
					context: { id: 'foreign-abort', signal: controller.signal },
					result: isNumber,
				}).promise
				controller.abort(reason)
				await expect(pending).rejects.toBe(reason)
				expect(foreign.alive).toBe(true)
				// Control: the abort really terminated the supplied worker, so the reading is about
				// ownership of `alive` rather than about a dispatch that did nothing.
				expect(foreign.worker.threadId).toBe(-1)
			} finally {
				await foreign.worker.terminate()
			}
		})
	})

	describe('job messageerror listener lifecycle', () => {
		it('attaches one stable listener for the job and removes it on settlement', async () => {
			const thread = await createThread(buildFixtureURL('double.ts'))
			try {
				const baseline = thread.worker.listenerCount('messageerror')
				const controller = new AbortController()
				const pending = new Job(thread, {
					input: 2,
					context: { id: 'listener-lifecycle', signal: controller.signal },
					result: isNumber,
				}).promise
				expect(thread.worker.listenerCount('messageerror')).toBe(baseline + 1)
				await expect(pending).resolves.toBe(4)
				expect(thread.worker.listenerCount('messageerror')).toBe(baseline)
			} finally {
				await thread.worker.terminate()
			}
		})
	})

	describe('createNodeWorker — protocol robustness (stray messages)', () => {
		it('ignores stray / foreign-id messages and still resolves the correct reply', async () => {
			// `stray.ts` posts a message with NO `id` and a well-formed reply for a DIFFERENT id BEFORE
			// its real reply. The `Job` drops both at its own id check (`src/server/Job.ts`, before
			// `isReply` runs), so the job still resolves its own correct value — a thread that chatters
			// on the channel can't corrupt a job.
			const worker = trackNodeWorker(
				teardown,
				createNodeWorker({
					script: buildFixtureURL('stray.ts'),
					input: isNumber,
					result: isNumber,
				}),
			)
			await expect(worker.enqueue(21)).resolves.toBe(42)
		})
	})

	describe('job option resolution', () => {
		it('carries an `undefined` input through to the thread', async () => {
			const thread = await createThread(buildFixtureURL('report-input.ts'))
			try {
				const reply = await new Job(thread, {
					input: undefined,
					context: { id: 'undefined-input', signal: new AbortController().signal },
					result: isString,
				}).promise
				expect(reply).toBe('undefined')
			} finally {
				await thread.worker.terminate()
			}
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
				'an undeclared key',
				{ context: { id: 'a', signal: AbortSignal.abort() }, result: isNumber, extra: true },
			],
		])('refuses %s with a ContractError', async ([, bag]) => {
			const thread = await createThread(buildFixtureURL('double.ts'))
			try {
				expect(() => Reflect.construct(Job, [thread, bag])).toThrow(ContractError)
			} finally {
				await thread.worker.terminate()
			}
		})

		it.for([-1, 1.5, Number.NaN, 2_147_483_648])(
			'refuses a grace of %s with a ContractError',
			async (grace) => {
				const thread = await createThread(buildFixtureURL('double.ts'))
				try {
					const bag = {
						input: 1,
						context: { id: 'grace', signal: new AbortController().signal },
						result: isNumber,
						grace,
					}
					expect(() => new Job(thread, bag)).toThrow(ContractError)
					expect(() => new Job(thread, bag)).toThrow(GRACE_LIMIT)
				} finally {
					await thread.worker.terminate()
				}
			},
		)

		it('names the bounds isQueueTimeout accepts and refuses just beyond them in the grace refusal', async () => {
			const bounds = GRACE_LIMIT.match(/(\d+)\.\.(\d+)/)
			const lower = Number(bounds?.[1])
			const upper = Number(bounds?.[2])
			expect(Number.isSafeInteger(lower)).toBe(true)
			expect(Number.isSafeInteger(upper)).toBe(true)
			expect(isQueueTimeout(lower)).toBe(true)
			expect(isQueueTimeout(upper)).toBe(true)
			expect(isQueueTimeout(lower - 1)).toBe(false)
			expect(isQueueTimeout(upper + 1)).toBe(false)
			const thread = await createThread(buildFixtureURL('double.ts'))
			try {
				const bag = {
					input: 1,
					context: { id: 'grace-bounds', signal: new AbortController().signal },
					result: isNumber,
					grace: upper + 1,
				}
				expect(() => new Job(thread, bag)).toThrow(`${lower}..${upper}`)
			} finally {
				await thread.worker.terminate()
			}
		})
	})
})
