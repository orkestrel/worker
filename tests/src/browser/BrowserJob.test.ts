import { afterEach, describe, expect, it } from 'vitest'
import { isNumber } from '@orkestrel/contract'
import { createTeardown } from '@orkestrel/test'
import { BrowserJob, createBrowserThread } from '@src/browser'
import { buildBrowserFixtureURL } from '../../setupBrowser.js'

// src/browser/BrowserJob.ts — a `BrowserJob` over a REAL module Web Worker in Chromium (no
// mocking): a reply carrying the job's own `id` that is not a well-formed envelope terminates
// the job, where a foreign-id message is ignored.

const teardown = createTeardown()

describe('BrowserJob', () => {
	afterEach(() => teardown.destroy())

	it('rejects with a malformed-reply error and evicts the thread when a reply carries the job id', async () => {
		const thread = await createBrowserThread(buildBrowserFixtureURL('malformed.ts'))
		teardown.add(() => thread.worker.terminate())

		const pending = new BrowserJob(thread, {
			input: 1,
			context: { id: 'malformed-reply', signal: new AbortController().signal },
			result: isNumber,
		}).promise

		await expect(pending).rejects.toThrow('malformed reply envelope from web worker')
		expect(thread.alive).toBe(false)
	})

	it('fulfills and keeps the thread alive when the result guard aborts the signal during a grace window', async () => {
		const thread = await createBrowserThread(buildBrowserFixtureURL('double.ts'))
		teardown.add(() => thread.worker.terminate())
		const controller = new AbortController()
		const started = performance.now()
		const pending = new BrowserJob(thread, {
			input: 21,
			context: { id: 'browser-grace-result-abort', signal: controller.signal },
			result: (value): value is number => {
				controller.abort('late-abort')
				return isNumber(value)
			},
			grace: 500,
		}).promise
		await expect(pending).resolves.toBe(42)
		expect(performance.now() - started).toBeLessThan(400)
		expect(thread.alive).toBe(true)
	})
})
