import { describe, expect, it } from 'vitest'
import { isJobContext } from '@src/core'

// src/core/validators.ts — the `isJobContext` guard `Job` and `BrowserJob` resolve their `context`
// option through, proven over real `AbortSignal` values and hostile inputs.

describe('isJobContext', () => {
	it('admits a record with a string id and an AbortSignal', () => {
		expect(isJobContext({ id: 'job', signal: new AbortController().signal })).toBe(true)
	})

	it('refuses a missing id or signal', () => {
		expect(isJobContext({ id: 'job' })).toBe(false)
		expect(isJobContext({ signal: new AbortController().signal })).toBe(false)
	})

	it('refuses a wrongly typed id or signal', () => {
		expect(isJobContext({ id: 1, signal: new AbortController().signal })).toBe(false)
		expect(isJobContext({ id: 'job', signal: {} })).toBe(false)
	})

	it('refuses a non-record', () => {
		expect(isJobContext(null)).toBe(false)
		expect(isJobContext(undefined)).toBe(false)
		expect(isJobContext('job')).toBe(false)
	})

	it('refuses an object that only inherits from AbortSignal.prototype', () => {
		expect(isJobContext({ id: 'job', signal: Object.create(AbortSignal.prototype) })).toBe(false)
	})

	it('contains a throwing context accessor and returns false', () => {
		expect(
			isJobContext({
				get id(): string {
					throw new Error('hostile id')
				},
			}),
		).toBe(false)
	})
})
