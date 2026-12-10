import { afterEach, describe, expect, it } from 'vitest'
import { isString } from '@orkestrel/contract'
import { createTeardown } from '@orkestrel/test'
import { BrowserJob, BrowserThread } from '@src/browser'
import { buildBrowserFixtureURL } from '../../setupBrowser.js'

// src/browser/BrowserThread.ts — a `BrowserThread` over a REAL module Web Worker in Chromium (no
// mocking): the `name` option reaches the `Worker` constructor, read back from inside the worker
// through the `reportName` fixture, and an unset name leaves the worker name empty.

const teardown = createTeardown()

describe('BrowserThread', () => {
	afterEach(() => teardown.destroy())

	it('forwards a given name to the worker', async () => {
		const thread = new BrowserThread(buildBrowserFixtureURL('reportName.ts'), { name: 'doubler' })
		teardown.add(() => thread.destroy())
		await thread.ready

		const reported = await new BrowserJob(thread, {
			input: 0,
			context: { id: 'report-name', signal: new AbortController().signal },
			result: isString,
		}).promise
		expect(reported).toBe('doubler')
	})

	it('leaves the worker name empty when the options bag is empty', async () => {
		const thread = new BrowserThread(buildBrowserFixtureURL('reportName.ts'), {})
		teardown.add(() => thread.destroy())
		await thread.ready

		const reported = await new BrowserJob(thread, {
			input: 0,
			context: { id: 'report-empty', signal: new AbortController().signal },
			result: isString,
		}).promise
		expect(reported).toBe('')
	})

	it('leaves the worker name empty when no options bag is given', async () => {
		const thread = new BrowserThread(buildBrowserFixtureURL('reportName.ts'))
		teardown.add(() => thread.destroy())
		await thread.ready

		const reported = await new BrowserJob(thread, {
			input: 0,
			context: { id: 'report-bare', signal: new AbortController().signal },
			result: isString,
		}).promise
		expect(reported).toBe('')
	})
})
