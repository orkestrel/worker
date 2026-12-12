import { describe, expect, it } from 'vitest'
import { isJobContext, isReply } from '@src/core'

// src/core/validators.ts — the `isJobContext` guard `Job` and `BrowserJob` resolve their `context`
// option through, proven over real `AbortSignal` values and hostile inputs, and the `isReply`
// guard they filter inbound messages with.

describe('isJobContext', () => {
	it('admits a record with a string id and an AbortSignal', () => {
		expect(isJobContext({ id: 'job', signal: new AbortController().signal })).toBe(true)
	})

	it('admits a queue context that also carries an attempt', () => {
		expect(isJobContext({ id: 'job', attempt: 2, signal: new AbortController().signal })).toBe(true)
	})

	it('refuses a record that lacks an id', () => {
		expect(isJobContext({ signal: new AbortController().signal })).toBe(false)
	})

	it('refuses a non-string id', () => {
		expect(isJobContext({ id: 1, signal: new AbortController().signal })).toBe(false)
	})

	it('refuses a record that lacks a signal', () => {
		expect(isJobContext({ id: 'job' })).toBe(false)
		expect(isJobContext({ id: 'job', attempt: 1 })).toBe(false)
	})

	it('refuses a signal that is not an AbortSignal', () => {
		expect(isJobContext({ id: 'job', signal: {} })).toBe(false)
		expect(isJobContext({ id: 'job', signal: 'aborted' })).toBe(false)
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
		expect(
			isJobContext({
				id: 'job',
				get signal(): AbortSignal {
					throw new Error('throwing signal')
				},
			}),
		).toBe(false)
	})
})

describe('isReply', () => {
	it('accepts a well-formed success reply, any value including falsy ones', () => {
		expect(isReply({ id: 'job-1', ok: true, value: 42 })).toBe(true)
		expect(isReply({ id: 'job-1', ok: true, value: 0 })).toBe(true)
		expect(isReply({ id: 'job-1', ok: true, value: undefined })).toBe(true)
		expect(isReply({ id: 'job-1', ok: true, value: null })).toBe(true)
	})

	it('accepts a well-formed failure reply with a string error', () => {
		expect(isReply({ id: 'job-1', ok: false, error: 'boom' })).toBe(true)
	})

	it('rejects a success envelope without its required value', () => {
		expect(isReply({ id: 'job-1', ok: true })).toBe(false)
	})

	it('rejects a failure whose error is not a string', () => {
		expect(isReply({ id: 'job-1', ok: false, error: 7 })).toBe(false)
		expect(isReply({ id: 'job-1', ok: false })).toBe(false)
	})

	it('rejects a malformed ok discriminant', () => {
		expect(isReply({ id: 'job-1', ok: 'yes', value: 1 })).toBe(false)
		expect(isReply({ id: 'job-1', value: 1 })).toBe(false)
	})

	it('rejects a missing or non-string id', () => {
		expect(isReply({ ok: true, value: 1 })).toBe(false)
		expect(isReply({ id: 1, ok: true, value: 1 })).toBe(false)
	})

	it('rejects non-records and stray messages without throwing', () => {
		expect(isReply(null)).toBe(false)
		expect(isReply(undefined)).toBe(false)
		expect(isReply('reply')).toBe(false)
		expect(isReply(42)).toBe(false)
		expect(isReply(['job-1'])).toBe(false)
	})

	it('contains hostile property getters and returns false', () => {
		expect(
			isReply({
				get id(): string {
					throw new Error('hostile id')
				},
			}),
		).toBe(false)
		expect(
			isReply({
				id: 'job-1',
				get ok(): boolean {
					throw new Error('hostile ok')
				},
			}),
		).toBe(false)
		expect(
			isReply({
				id: 'job-1',
				ok: false,
				get error(): string {
					throw new Error('hostile error')
				},
			}),
		).toBe(false)
	})
})
