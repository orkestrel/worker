import type { ServiceWorkerFetchEvent, ServiceWorkerLifecycleEvent } from '@src/browser'
import { afterEach, describe, expect, it } from 'vitest'
import { isNumber } from '@orkestrel/contract'
import { createTeardown, waitForCondition } from '@orkestrel/test'
import { serveServiceWorker, serveWebWorker } from '@src/browser'
import { buildBrowserFixtureURL } from '../../setupBrowser.js'

const teardown = createTeardown()

describe('serveWebWorker', () => {
	it('executes run envelopes over a MessageChannel port and ignores main-thread globals', async () => {
		serveWebWorker<number, number>({ input: isNumber, handler: (n) => n * 3 })

		const channel = new MessageChannel()
		channel.port1.start()
		channel.port2.start()

		serveWebWorker<number, number>({
			input: isNumber,
			handler: (n) => n + 10,
			port: channel.port2,
		})

		const reply = await new Promise<unknown>((resolve) => {
			channel.port1.addEventListener('message', (event) => resolve(event.data), { once: true })
			channel.port1.postMessage({ id: 'r1', job: 'j1', command: 'run', input: 32 })
		})
		expect(reply).toEqual({ id: 'r1', ok: true, value: 42 })

		const guardFailure = await new Promise<unknown>((resolve) => {
			channel.port1.addEventListener('message', (event) => resolve(event.data), { once: true })
			channel.port1.postMessage({ id: 'r2', job: 'j2', command: 'run', input: 'not-a-number' })
		})
		expect(guardFailure).toEqual({
			id: 'r2',
			ok: false,
			error: 'input did not satisfy input guard',
		})
	})

	it('auto-starts a MessageChannel port without caller start', async () => {
		const channel = new MessageChannel()
		channel.port1.start()

		serveWebWorker<number, number>({
			input: isNumber,
			handler: (n) => n * 2,
			port: channel.port2,
		})

		const reply = await new Promise<unknown>((resolve) => {
			channel.port1.addEventListener('message', (event) => resolve(event.data), { once: true })
			channel.port1.postMessage({ id: 'auto-1', job: 'j-auto-1', command: 'run', input: 21 })
		})
		expect(reply).toEqual({ id: 'auto-1', ok: true, value: 42 })
	})

	it('registers one listener and cleans up abort state across sequential jobs', async () => {
		const listeners: Array<(event: MessageEvent) => void> = []
		const posted: unknown[] = []
		const starts: number[] = []
		const startedIds: string[] = []
		const abortedIds: string[] = []

		serveWebWorker<number, number>({
			input: isNumber,
			handler: (ms, { id, signal }) =>
				new Promise<number>((resolve, reject) => {
					startedIds.push(id)
					if (signal.aborted) {
						abortedIds.push(id)
						reject(new Error('aborted'))
						return
					}
					signal.addEventListener(
						'abort',
						() => {
							abortedIds.push(id)
							reject(new Error('aborted'))
						},
						{ once: true },
					)
					setTimeout(() => resolve(ms), ms)
				}),
			port: {
				start: () => {
					starts.push(1)
				},
				addEventListener: (_type, listener) => {
					listeners.push(listener)
				},
				postMessage: (message) => {
					posted.push(message)
				},
			},
		})

		expect(starts).toEqual([1])
		expect(listeners.length).toBe(1)

		listeners[0]?.(
			new MessageEvent('message', {
				data: { id: 'r1', job: 'j1', command: 'run', input: 5_000 },
			}),
		)
		await waitForCondition('first job started', () => startedIds.includes('j1'), {
			budget: 1_000,
			interval: 5,
		})
		listeners[0]?.(
			new MessageEvent('message', {
				data: { id: 'r1', command: 'abort' },
			}),
		)
		await waitForCondition('aborted job reply', () => posted.length >= 1, {
			budget: 1_000,
			interval: 5,
		})
		expect(posted[0]).toEqual({ id: 'r1', ok: false, error: 'aborted' })
		expect(abortedIds).toEqual(['j1'])

		listeners[0]?.(
			new MessageEvent('message', {
				data: { id: 'r2', job: 'j2', command: 'run', input: 5 },
			}),
		)
		await waitForCondition('second job reply', () => posted.length >= 2, {
			budget: 1_000,
			interval: 5,
		})
		expect(posted[1]).toEqual({ id: 'r2', ok: true, value: 5 })

		listeners[0]?.(
			new MessageEvent('message', {
				data: { id: 'r2', command: 'abort' },
			}),
		)
		listeners[0]?.(
			new MessageEvent('message', {
				data: { id: 'r3', job: 'j3', command: 'run', input: 6 },
			}),
		)
		await waitForCondition('third job reply', () => posted.length >= 3, {
			budget: 1_000,
			interval: 5,
		})
		expect(posted[2]).toEqual({ id: 'r3', ok: true, value: 6 })
		expect(listeners.length).toBe(1)
		expect(abortedIds).toEqual(['j1'])
	})
})

// Each case registers `serveServiceWorker` on a recorder `ServiceWorkerTarget` passed inline,
// dispatches recorded `install` / `activate` / `fetch` events by hand, and reads Chromium's real
// Cache Storage under a cache name unique to the case, deleted again in `afterEach`.
describe('serveServiceWorker', () => {
	afterEach(() => teardown.destroy())

	it('registers nothing on a window scope and refuses invalid options', () => {
		expect(() => serveServiceWorker({ cache: { name: 'app', version: '1' } })).not.toThrow()
		expect(() => serveServiceWorker({ cache: { name: '', version: '1' } })).toThrow(
			'serveServiceWorker requires cache.name and cache.version as non-empty strings',
		)
		expect(() => serveServiceWorker({ cache: { name: 'app', version: '' } })).toThrow(
			'serveServiceWorker requires cache.name and cache.version as non-empty strings',
		)
		expect(() => Reflect.apply(serveServiceWorker, undefined, [{ cache: null }])).toThrow(
			'serveServiceWorker requires cache.name and cache.version as non-empty strings',
		)
		expect(() =>
			Reflect.apply(serveServiceWorker, undefined, [
				{ cache: { name: 'app', version: '1' }, assets: ['/', 1] },
			]),
		).toThrow('serveServiceWorker requires assets as an array of strings')
		expect(() =>
			Reflect.apply(serveServiceWorker, undefined, [
				{ cache: { name: 'app', version: '1' }, source: 1 },
			]),
		).toThrow('serveServiceWorker requires source as a string or a URL')
		expect(() =>
			Reflect.apply(serveServiceWorker, undefined, [
				{ cache: { name: 'app', version: '1' }, shell: 1 },
			]),
		).toThrow('serveServiceWorker requires shell as a string')
		expect(() =>
			Reflect.apply(serveServiceWorker, undefined, [
				{ cache: { name: 'app', version: '1' }, immediate: 'yes' },
			]),
		).toThrow('serveServiceWorker requires immediate as a boolean')
		expect(() =>
			Reflect.apply(serveServiceWorker, undefined, [
				{ cache: { name: 'app', version: '1' }, route: 'cache' },
			]),
		).toThrow('serveServiceWorker requires route as a function')
	})

	it('precaches deduplicated same-origin source entries and skips waiting when immediate', async () => {
		const name = `sw-${crypto.randomUUID()}`
		teardown.add(() => caches.delete(`${name}-1`).then(() => undefined))
		const listeners: Array<
			readonly [type: string, listener: (event: ServiceWorkerFetchEvent) => void]
		> = []
		const waits: Array<Promise<unknown>> = []
		const calls: string[] = []
		const script = new URL('/sw.js', location.origin).href
		const asset = buildBrowserFixtureURL('double.ts')
		const body = JSON.stringify([asset.pathname, 'https://example.com/lib.js', asset.href])
		serveServiceWorker({
			cache: { name, version: '1' },
			source: `data:application/json,${encodeURIComponent(body)}`,
			assets: ['/never-read.js'],
			immediate: true,
			target: {
				location: { origin: location.origin, href: script },
				clients: { claim: () => Promise.resolve(void calls.push('claim')) },
				skipWaiting: () => Promise.resolve(void calls.push('skip')),
				addEventListener: (
					type: 'install' | 'activate' | 'fetch',
					listener:
						| ((event: ServiceWorkerLifecycleEvent) => void)
						| ((event: ServiceWorkerFetchEvent) => void),
				) => void listeners.push([type, listener]),
			},
		})
		expect(listeners.map(([type]) => type)).toEqual(['install', 'activate', 'fetch'])

		listeners
			.filter(([type]) => type === 'install')
			.forEach(([, listener]) =>
				listener({
					request: new Request(script),
					respondWith: () => undefined,
					waitUntil: (promise) => void waits.push(promise),
				}),
			)
		await Promise.all(waits)

		const stored = await (await caches.open(`${name}-1`)).keys()
		expect(stored.map((request) => request.url)).toEqual([asset.href])
		expect(calls).toEqual(['skip'])
	})

	it('falls back to the assets for a malformed source and waits without immediate', async () => {
		const name = `sw-${crypto.randomUUID()}`
		teardown.add(() => caches.delete(`${name}-1`).then(() => undefined))
		const listeners: Array<
			readonly [type: string, listener: (event: ServiceWorkerFetchEvent) => void]
		> = []
		const waits: Array<Promise<unknown>> = []
		const calls: string[] = []
		const script = new URL('/sw.js', location.origin).href
		const asset = buildBrowserFixtureURL('slow.ts')
		serveServiceWorker({
			cache: { name, version: '1' },
			source: 'data:application/json,%5Bbroken',
			assets: [asset.pathname],
			target: {
				location: { origin: location.origin, href: script },
				clients: { claim: () => Promise.resolve(void calls.push('claim')) },
				skipWaiting: () => Promise.resolve(void calls.push('skip')),
				addEventListener: (
					type: 'install' | 'activate' | 'fetch',
					listener:
						| ((event: ServiceWorkerLifecycleEvent) => void)
						| ((event: ServiceWorkerFetchEvent) => void),
				) => void listeners.push([type, listener]),
			},
		})

		listeners
			.filter(([type]) => type !== 'fetch')
			.forEach(([, listener]) =>
				listener({
					request: new Request(script),
					respondWith: () => undefined,
					waitUntil: (promise) => void waits.push(promise),
				}),
			)
		await Promise.all(waits)

		const stored = await (await caches.open(`${name}-1`)).keys()
		expect(stored.map((request) => request.url)).toEqual([asset.href])
		expect(calls).toEqual([])
	})

	it('deletes only older versions of its own cache name on activate and claims when immediate', async () => {
		const name = `sw-${crypto.randomUUID()}`
		teardown.add(() =>
			Promise.all([
				caches.delete(`${name}-0`),
				caches.delete(`${name}-1`),
				caches.delete(`other-${name}-0`),
			]).then(() => undefined),
		)
		await Promise.all([
			caches.open(`${name}-0`),
			caches.open(`${name}-1`),
			caches.open(`other-${name}-0`),
		])
		const listeners: Array<
			readonly [type: string, listener: (event: ServiceWorkerFetchEvent) => void]
		> = []
		const waits: Array<Promise<unknown>> = []
		const calls: string[] = []
		const script = new URL('/sw.js', location.origin).href
		serveServiceWorker({
			cache: { name, version: '1' },
			immediate: true,
			target: {
				location: { origin: location.origin, href: script },
				clients: { claim: () => Promise.resolve(void calls.push('claim')) },
				skipWaiting: () => Promise.resolve(void calls.push('skip')),
				addEventListener: (
					type: 'install' | 'activate' | 'fetch',
					listener:
						| ((event: ServiceWorkerLifecycleEvent) => void)
						| ((event: ServiceWorkerFetchEvent) => void),
				) => void listeners.push([type, listener]),
			},
		})

		listeners
			.filter(([type]) => type === 'activate')
			.forEach(([, listener]) =>
				listener({
					request: new Request(script),
					respondWith: () => undefined,
					waitUntil: (promise) => void waits.push(promise),
				}),
			)
		await Promise.all(waits)

		const remaining = (await caches.keys()).filter((key) => key.includes(name)).sort()
		expect(remaining).toEqual([`other-${name}-0`, `${name}-1`])
		expect(calls).toEqual(['claim'])
	})

	it('leaves every bypassed request unanswered and answers a plain same-origin GET', async () => {
		const name = `sw-${crypto.randomUUID()}`
		teardown.add(() => caches.delete(`${name}-1`).then(() => undefined))
		const listeners: Array<
			readonly [type: string, listener: (event: ServiceWorkerFetchEvent) => void]
		> = []
		const waits: Array<Promise<unknown>> = []
		const responses: Array<Promise<Response>> = []
		const script = new URL('/sw.js', location.origin).href
		const source = new URL('/sw-assets.json', location.origin).href
		const asset = buildBrowserFixtureURL('double.ts').href
		serveServiceWorker({
			cache: { name, version: '1' },
			source: '/sw-assets.json',
			target: {
				location: { origin: location.origin, href: script },
				clients: { claim: () => Promise.resolve() },
				skipWaiting: () => Promise.resolve(),
				addEventListener: (
					type: 'install' | 'activate' | 'fetch',
					listener:
						| ((event: ServiceWorkerLifecycleEvent) => void)
						| ((event: ServiceWorkerFetchEvent) => void),
				) => void listeners.push([type, listener]),
			},
		})

		const bypassed = [
			new Request(asset, { method: 'POST', body: 'payload' }),
			new Request('https://example.com/lib.js'),
			new Request(asset, { headers: { Range: 'bytes=0-9' } }),
			new Request(script),
			new Request(source),
		]
		bypassed.forEach((request) =>
			listeners
				.filter(([type]) => type === 'fetch')
				.forEach(([, listener]) =>
					listener({
						request,
						respondWith: (response) => void responses.push(Promise.resolve(response)),
						waitUntil: (promise) => void waits.push(promise),
					}),
				),
		)
		expect(responses).toEqual([])

		listeners
			.filter(([type]) => type === 'fetch')
			.forEach(([, listener]) =>
				listener({
					request: new Request(asset),
					respondWith: (response) => void responses.push(Promise.resolve(response)),
					waitUntil: (promise) => void waits.push(promise),
				}),
			)
		expect(responses.length).toBe(1)
		await Promise.all(responses)
		await Promise.all(waits)
	})

	it('answers cache hits from the cache and stores a storable miss with its headers unchanged', async () => {
		const name = `sw-${crypto.randomUUID()}`
		teardown.add(() => caches.delete(`${name}-1`).then(() => undefined))
		const hit = buildBrowserFixtureURL('double.ts').href
		const miss = buildBrowserFixtureURL('slow.ts').href
		const storage = await caches.open(`${name}-1`)
		await storage.put(hit, new Response('cached'))
		const listeners: Array<
			readonly [type: string, listener: (event: ServiceWorkerFetchEvent) => void]
		> = []
		const waits: Array<Promise<unknown>> = []
		const responses: Array<Promise<Response>> = []
		const script = new URL('/sw.js', location.origin).href
		serveServiceWorker({
			cache: { name, version: '1' },
			target: {
				location: { origin: location.origin, href: script },
				clients: { claim: () => Promise.resolve() },
				skipWaiting: () => Promise.resolve(),
				addEventListener: (
					type: 'install' | 'activate' | 'fetch',
					listener:
						| ((event: ServiceWorkerLifecycleEvent) => void)
						| ((event: ServiceWorkerFetchEvent) => void),
				) => void listeners.push([type, listener]),
			},
		})

		const requests = [new Request(hit), new Request(miss)]
		requests.forEach((request) =>
			listeners
				.filter(([type]) => type === 'fetch')
				.forEach(([, listener]) =>
					listener({
						request,
						respondWith: (response) => void responses.push(Promise.resolve(response)),
						waitUntil: (promise) => void waits.push(promise),
					}),
				),
		)
		const [cached, fetched] = await Promise.all(responses)
		expect(await cached?.text()).toBe('cached')
		expect(fetched?.status).toBe(200)
		await Promise.all(waits)

		const stored = await storage.match(miss)
		expect(stored?.headers.get('content-type')).toBe(fetched?.headers.get('content-type'))
		expect(await stored?.text()).toBe(await (await fetch(miss)).text())
	})

	it('routes network, revalidate, and bypass strategies and refreshes the cache', async () => {
		const name = `sw-${crypto.randomUUID()}`
		teardown.add(() => caches.delete(`${name}-1`).then(() => undefined))
		const network = buildBrowserFixtureURL('double.ts').href
		const revalidate = buildBrowserFixtureURL('slow.ts').href
		const bypass = buildBrowserFixtureURL('badResult.ts').href
		const storage = await caches.open(`${name}-1`)
		await storage.put(network, new Response('stale'))
		await storage.put(revalidate, new Response('stale'))
		const listeners: Array<
			readonly [type: string, listener: (event: ServiceWorkerFetchEvent) => void]
		> = []
		const waits: Array<Promise<unknown>> = []
		const responses: Array<Promise<Response>> = []
		const script = new URL('/sw.js', location.origin).href
		serveServiceWorker({
			cache: { name, version: '1' },
			route: (url) =>
				url.href === network ? 'network' : url.href === revalidate ? 'revalidate' : 'bypass',
			target: {
				location: { origin: location.origin, href: script },
				clients: { claim: () => Promise.resolve() },
				skipWaiting: () => Promise.resolve(),
				addEventListener: (
					type: 'install' | 'activate' | 'fetch',
					listener:
						| ((event: ServiceWorkerLifecycleEvent) => void)
						| ((event: ServiceWorkerFetchEvent) => void),
				) => void listeners.push([type, listener]),
			},
		})

		const requests = [new Request(network), new Request(revalidate), new Request(bypass)]
		requests.forEach((request) =>
			listeners
				.filter(([type]) => type === 'fetch')
				.forEach(([, listener]) =>
					listener({
						request,
						respondWith: (response) => void responses.push(Promise.resolve(response)),
						waitUntil: (promise) => void waits.push(promise),
					}),
				),
		)
		expect(responses.length).toBe(2)
		const [fresh, stale] = await Promise.all(responses)
		const expected = await (await fetch(network)).text()
		expect(await fresh?.text()).toBe(expected)
		expect(await stale?.text()).toBe('stale')
		await Promise.all(waits)
		await Promise.all(waits)

		expect(await (await storage.match(network))?.text()).toBe(expected)
		expect(await (await storage.match(revalidate))?.text()).toBe(
			await (await fetch(revalidate)).text(),
		)
		expect(await storage.match(bypass)).toBeUndefined()
	})

	it('falls back to the cached entry, then the navigation shell, then a network error when offline', async () => {
		const name = `sw-${crypto.randomUUID()}`
		teardown.add(() => caches.delete(`${name}-1`).then(() => undefined))
		const cachedURL = buildBrowserFixtureURL('double.ts').href
		const missingURL = buildBrowserFixtureURL('slow.ts').href
		const shell = buildBrowserFixtureURL('transferEcho.ts')
		const storage = await caches.open(`${name}-1`)
		await storage.put(cachedURL, new Response('offline copy'))
		await storage.put(shell.href, new Response('shell page'))
		// A mismatched integrity makes the same-origin fetch reject, standing in for a lost network.
		const integrity = `sha256-${'A'.repeat(43)}=`
		const listeners: Array<
			readonly [type: string, listener: (event: ServiceWorkerFetchEvent) => void]
		> = []
		const waits: Array<Promise<unknown>> = []
		const responses: Array<Promise<Response>> = []
		const script = new URL('/sw.js', location.origin).href
		serveServiceWorker({
			cache: { name, version: '1' },
			shell: shell.pathname,
			route: () => 'network',
			target: {
				location: { origin: location.origin, href: script },
				clients: { claim: () => Promise.resolve() },
				skipWaiting: () => Promise.resolve(),
				addEventListener: (
					type: 'install' | 'activate' | 'fetch',
					listener:
						| ((event: ServiceWorkerLifecycleEvent) => void)
						| ((event: ServiceWorkerFetchEvent) => void),
				) => void listeners.push([type, listener]),
			},
		})

		// A page cannot construct a `navigate` request, so the browser-produced mode is stood in by
		// an own `mode` property on a real request.
		const requests = [
			new Request(cachedURL, { integrity }),
			Object.defineProperty(new Request(missingURL, { integrity }), 'mode', { value: 'navigate' }),
			new Request(missingURL, { integrity }),
		]
		requests.forEach((request) =>
			listeners
				.filter(([type]) => type === 'fetch')
				.forEach(([, listener]) =>
					listener({
						request,
						respondWith: (response) => void responses.push(Promise.resolve(response)),
						waitUntil: (promise) => void waits.push(promise),
					}),
				),
		)
		const [copy, page, failure] = await Promise.all(responses)
		expect(await copy?.text()).toBe('offline copy')
		expect(await page?.text()).toBe('shell page')
		expect(failure?.type).toBe('error')
		await Promise.all(waits)
	})
})
