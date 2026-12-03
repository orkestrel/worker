import { describe, expect, it } from 'vitest'
import {
	collectServiceWorkerAssets,
	isServiceWorkerTarget,
	isWebReply,
	isWebWorkerPort,
	matchesServiceWorkerBypass,
	matchesStorableResponse,
	registerServiceWorker,
	resolveServiceWorkerStrategy,
	supportsServiceWorker,
	supportsWebWorker,
} from '@src/browser'
import { buildBrowserFixtureURL } from '../../setupBrowser.js'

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

	describe('registerServiceWorker', () => {
		it('rejects an already-aborted signal with its exact non-Error reason', async () => {
			const reason = Object.freeze({ code: 'STOP' })
			await expect(
				registerServiceWorker('/sw.js', { signal: AbortSignal.abort('stop') }),
			).rejects.toBe('stop')
			await expect(
				registerServiceWorker('/sw.js', { signal: AbortSignal.abort(reason) }),
			).rejects.toBe(reason)
		})
	})

	describe('isServiceWorkerTarget', () => {
		it('accepts a structural Service Worker scope and refuses a window and incomplete scopes', () => {
			const location = { origin: 'https://example.com', href: 'https://example.com/sw.js' }
			expect(
				isServiceWorkerTarget({
					location,
					clients: { claim: () => Promise.resolve() },
					skipWaiting: () => Promise.resolve(),
					addEventListener: () => undefined,
				}),
			).toBe(true)
			expect(isServiceWorkerTarget(globalThis)).toBe(false)
			expect(
				isServiceWorkerTarget({
					location,
					clients: { claim: () => Promise.resolve() },
					skipWaiting: () => Promise.resolve(),
					addEventListener: () => undefined,
					document: {},
				}),
			).toBe(false)
			expect(
				isServiceWorkerTarget({
					location,
					clients: {},
					skipWaiting: () => Promise.resolve(),
					addEventListener: () => undefined,
				}),
			).toBe(false)
			expect(
				isServiceWorkerTarget({
					location: { origin: 'https://example.com' },
					clients: { claim: () => Promise.resolve() },
					skipWaiting: () => Promise.resolve(),
					addEventListener: () => undefined,
				}),
			).toBe(false)
			expect(
				isServiceWorkerTarget({
					location,
					clients: { claim: () => Promise.resolve() },
					addEventListener: () => undefined,
				}),
			).toBe(false)
			expect(isServiceWorkerTarget(null)).toBe(false)
			expect(isServiceWorkerTarget([])).toBe(false)
		})

		it('returns false for a throwing accessor and a revoked proxy', () => {
			expect(
				isServiceWorkerTarget({
					get location(): never {
						throw new Error('hostile getter')
					},
					clients: { claim: () => Promise.resolve() },
					skipWaiting: () => Promise.resolve(),
					addEventListener: () => undefined,
				}),
			).toBe(false)
			const revocable = Proxy.revocable({}, {})
			revocable.revoke()
			expect(isServiceWorkerTarget(revocable.proxy)).toBe(false)
		})
	})

	describe('matchesStorableResponse', () => {
		it('admits a real same-origin 200 response', async () => {
			const response = await fetch(buildBrowserFixtureURL('double.ts'))
			expect(response.type).toBe('basic')
			expect(matchesStorableResponse(response)).toBe(true)
		})

		it('refuses partial, opaque, redirected, constructed, no-store, and Vary-star responses', () => {
			const headers = new Headers()
			expect(
				matchesStorableResponse({ status: 200, type: 'basic', redirected: false, headers }),
			).toBe(true)
			expect(
				matchesStorableResponse({ status: 206, type: 'basic', redirected: false, headers }),
			).toBe(false)
			expect(
				matchesStorableResponse({ status: 0, type: 'opaque', redirected: false, headers }),
			).toBe(false)
			expect(
				matchesStorableResponse({ status: 200, type: 'basic', redirected: true, headers }),
			).toBe(false)
			expect(matchesStorableResponse(new Response('constructed'))).toBe(false)
			expect(
				matchesStorableResponse({
					status: 200,
					type: 'basic',
					redirected: false,
					headers: new Headers({ 'Cache-Control': 'private, No-Store' }),
				}),
			).toBe(false)
			expect(
				matchesStorableResponse({
					status: 200,
					type: 'basic',
					redirected: false,
					headers: new Headers({ Vary: 'Accept, *' }),
				}),
			).toBe(false)
			expect(
				matchesStorableResponse({
					status: 200,
					type: 'basic',
					redirected: false,
					headers: new Headers({ Vary: 'Accept', 'Cache-Control': 'no-cache' }),
				}),
			).toBe(true)
		})
	})

	describe('matchesServiceWorkerBypass', () => {
		it('bypasses each excluded request and answers a plain same-origin GET', () => {
			const location = { origin: 'https://example.com', href: 'https://example.com/sw.js' }
			const source = 'https://example.com/sw-assets.json'
			const headers = new Headers()
			expect(
				matchesServiceWorkerBypass(
					{
						method: 'GET',
						url: 'https://example.com/app.js',
						headers,
						cache: 'default',
						mode: 'cors',
					},
					location,
					source,
				),
			).toBe(false)
			expect(
				matchesServiceWorkerBypass(
					{
						method: 'POST',
						url: 'https://example.com/app.js',
						headers,
						cache: 'default',
						mode: 'cors',
					},
					location,
				),
			).toBe(true)
			expect(
				matchesServiceWorkerBypass(
					{
						method: 'GET',
						url: 'https://cdn.example.org/app.js',
						headers,
						cache: 'default',
						mode: 'cors',
					},
					location,
				),
			).toBe(true)
			expect(
				matchesServiceWorkerBypass(
					{
						method: 'GET',
						url: 'https://example.com/model.bin',
						headers: new Headers({ Range: 'bytes=0-99' }),
						cache: 'default',
						mode: 'cors',
					},
					location,
				),
			).toBe(true)
			expect(
				matchesServiceWorkerBypass(
					{
						method: 'GET',
						url: 'https://example.com/app.js',
						headers,
						cache: 'only-if-cached',
						mode: 'no-cors',
					},
					location,
				),
			).toBe(true)
			expect(
				matchesServiceWorkerBypass(
					{
						method: 'GET',
						url: 'https://example.com/app.js',
						headers,
						cache: 'only-if-cached',
						mode: 'same-origin',
					},
					location,
				),
			).toBe(false)
			expect(
				matchesServiceWorkerBypass(
					{
						method: 'GET',
						url: 'https://example.com/sw.js',
						headers,
						cache: 'default',
						mode: 'cors',
					},
					location,
				),
			).toBe(true)
			expect(
				matchesServiceWorkerBypass(
					{ method: 'GET', url: source, headers, cache: 'default', mode: 'cors' },
					location,
					source,
				),
			).toBe(true)
		})
	})

	describe('resolveServiceWorkerStrategy', () => {
		it('defaults to network for a navigation and cache otherwise, and prefers a defined route', () => {
			const asset = new Request('https://example.com/app.js')
			const navigation = Object.defineProperty(new Request('https://example.com/'), 'mode', {
				value: 'navigate',
			})
			expect(resolveServiceWorkerStrategy(asset)).toBe('cache')
			expect(resolveServiceWorkerStrategy(navigation)).toBe('network')
			expect(resolveServiceWorkerStrategy(asset, () => undefined)).toBe('cache')
			expect(
				resolveServiceWorkerStrategy(asset, (url) =>
					url.pathname.endsWith('.js') ? 'revalidate' : undefined,
				),
			).toBe('revalidate')
			expect(resolveServiceWorkerStrategy(navigation, () => 'bypass')).toBe('bypass')
		})
	})

	describe('collectServiceWorkerAssets', () => {
		it('returns the assets as given without a source', async () => {
			const location = { origin: 'https://example.com', href: 'https://example.com/sw.js' }
			await expect(collectServiceWorkerAssets(location, ['/', '/app.js'])).resolves.toEqual([
				'/',
				'/app.js',
			])
		})

		it('keeps only same-origin source entries as absolute URLs', async () => {
			const location = { origin: 'https://example.com', href: 'https://example.com/app/sw.js' }
			const body = JSON.stringify(['index.html', '/app.js', 'https://cdn.example.org/lib.js'])
			const source = `data:application/json,${encodeURIComponent(body)}`
			await expect(collectServiceWorkerAssets(location, ['/fallback'], source)).resolves.toEqual([
				'https://example.com/app/index.html',
				'https://example.com/app.js',
			])
		})

		it('falls back to the assets for a malformed, non-array, failed, or non-ok source', async () => {
			const location = { origin: globalThis.location.origin, href: globalThis.location.href }
			const fallback = ['/fallback']
			await expect(
				collectServiceWorkerAssets(location, fallback, 'data:application/json,%7Bnot-json'),
			).resolves.toEqual(fallback)
			await expect(
				collectServiceWorkerAssets(
					location,
					fallback,
					`data:application/json,${encodeURIComponent('{"assets":["/a"]}')}`,
				),
			).resolves.toEqual(fallback)
			await expect(
				collectServiceWorkerAssets(
					location,
					fallback,
					`data:application/json,${encodeURIComponent('["/a", 1]')}`,
				),
			).resolves.toEqual(fallback)
			await expect(
				collectServiceWorkerAssets(location, fallback, 'http://127.0.0.1:1/sw-assets.json'),
			).resolves.toEqual(fallback)
		})
	})
})
