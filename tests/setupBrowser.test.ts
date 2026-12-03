import { describe, expect, it } from 'vitest'
import { buildBrowserFixtureURL, isArrayBufferPayload, isTransferReply } from './setupBrowser.js'

describe('browser setup helpers', () => {
	it('builds fixture module URLs and narrows ArrayBuffer transfer payloads cleanly', () => {
		expect(buildBrowserFixtureURL('double.ts').href).toContain('double.ts')
		const buf = new Uint8Array([1, 2, 3]).buffer
		expect(isArrayBufferPayload(buf)).toBe(true)
		expect(isArrayBufferPayload('not-a-buffer')).toBe(false)
		expect(isTransferReply({ sum: 6, buffer: buf })).toBe(true)
		expect(isTransferReply({ sum: 'bad', buffer: buf })).toBe(false)
	})
})
