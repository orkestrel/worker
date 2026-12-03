import { describe, expect, it } from 'vitest'
import { isWebReply, isWebWorkerPort, supportsServiceWorker, supportsWebWorker } from '@src/browser'

describe('browser helpers', () => {
	describe('isWebReply', () => {
		it('accepts matching success and failure envelopes and rejects others', () => {
			expect(isWebReply({ id: 'a1', ok: true, value: 99 }, 'a1')).toBe(true)
			expect(isWebReply({ id: 'a1', ok: false, error: 'boom' }, 'a1')).toBe(true)
			expect(isWebReply({ id: 'other', ok: true, value: 99 }, 'a1')).toBe(false)
			expect(isWebReply({ id: 'a1', ok: true }, 'a1')).toBe(false)
			expect(isWebReply({ id: 'a1', ok: false, error: 123 }, 'a1')).toBe(false)
			expect(isWebReply(null, 'a1')).toBe(false)
		})
	})

	describe('supportsWebWorker', () => {
		it('reports Web Worker constructor support in Chromium', () => {
			expect(supportsWebWorker()).toBe(true)
		})
	})

	describe('supportsServiceWorker', () => {
		it('reports a boolean matching navigator serviceWorker presence', () => {
			expect(supportsServiceWorker()).toBe('serviceWorker' in navigator)
		})
	})

	describe('isWebWorkerPort', () => {
		it('accepts MessageChannel ports and refuses window globals', () => {
			const channel = new MessageChannel()
			expect(isWebWorkerPort(channel.port1)).toBe(true)
			expect(isWebWorkerPort(globalThis)).toBe(false)
			expect(isWebWorkerPort(null)).toBe(false)
		})
	})
})
