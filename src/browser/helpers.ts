import type {
	ServeServiceWorkerOptions,
	ServiceWorkerHandle,
	ServiceWorkerOptions,
	ServiceWorkerStrategy,
	ServiceWorkerTarget,
	WebReply,
	WebWorkerPort,
} from './types.js'
import { arrayOf, attempt, isRecord, isString } from '@orkestrel/contract'

/**
 * Narrows an unknown scope or port value to a {@link WebWorkerPort}.
 *
 * @remarks
 * Rejects main-thread DOM windows that expose `document` and accepts dedicated worker globals
 * or `MessagePort` instances exposing `postMessage` and `addEventListener`.
 *
 * @param value - The candidate scope or port object
 * @returns True if the value satisfies {@link WebWorkerPort}; false otherwise
 *
 * @example
 * ```ts
 * import { isWebWorkerPort } from '@orkestrel/worker/browser'
 *
 * const channel = new MessageChannel()
 * isWebWorkerPort(channel.port1) // true
 * ```
 */
export function isWebWorkerPort(value: unknown): value is WebWorkerPort {
	if (typeof value !== 'object' || value === null || Array.isArray(value)) return false
	if ('document' in value) return false
	return (
		'postMessage' in value &&
		typeof value.postMessage === 'function' &&
		'addEventListener' in value &&
		typeof value.addEventListener === 'function'
	)
}

/**
 * Narrows an inbound worker message to a {@link WebReply} for a correlation `id`.
 *
 * @remarks
 * Validates non-throwing own properties against the wire contract so unrelated or hostile
 * messages are ignored without throwing.
 *
 * @param value - The inbound message payload
 * @param id - The expected per-dispatch correlation identifier
 * @returns True if the payload is a matching well-formed reply; false otherwise
 *
 * @example
 * ```ts
 * import { isWebReply } from '@orkestrel/worker/browser'
 *
 * isWebReply({ id: 'job-1', ok: true, value: 42 }, 'job-1') // true
 * ```
 */
export function isWebReply(value: unknown, id: string): value is WebReply {
	const outcome = attempt(() => {
		if (!isRecord(value)) return false
		if (value.id !== id) return false
		if (value.ok === true) return 'value' in value
		return value.ok === false && isString(value.error)
	})
	return outcome.success && outcome.value
}

/**
 * Checks whether the current browser environment exposes the Web `Worker` constructor.
 *
 * @remarks
 * Reads `globalThis.Worker` without throwing across DOM windows or worker scopes.
 *
 * @returns True if module Web Workers can be constructed; false otherwise
 *
 * @example
 * ```ts
 * import { supportsWebWorker } from '@orkestrel/worker/browser'
 *
 * supportsWebWorker() // true in Chromium
 * ```
 */
export function supportsWebWorker(): boolean {
	return typeof globalThis.Worker === 'function'
}

/**
 * Checks whether the current secure context exposes `navigator.serviceWorker`.
 *
 * @remarks
 * Returns `false` in insecure HTTP origins, `file://` pages, or worker globals lacking Service
 * Worker registration support.
 *
 * @returns True if Service Workers can be registered; false otherwise
 *
 * @example
 * ```ts
 * import { supportsServiceWorker } from '@orkestrel/worker/browser'
 *
 * supportsServiceWorker() // true on HTTPS / 127.0.0.1 in Chromium
 * ```
 */
export function supportsServiceWorker(): boolean {
	return (
		typeof globalThis.navigator === 'object' &&
		globalThis.navigator !== null &&
		'serviceWorker' in globalThis.navigator
	)
}

/**
 * Registers a Service Worker script in a supporting browser context and returns its handle.
 *
 * @remarks
 * Rejects immediately with the exact `options.signal.reason` when the signal is already aborted,
 * and with an `Error` when `navigator.serviceWorker` is unavailable, avoiding silent partial state
 * on insecure origins.
 *
 * @param script - The Service Worker module or classic script URL
 * @param options - Optional registration scope, module type, cache mode, and `AbortSignal`
 * @returns A {@link ServiceWorkerHandle} wrapping the live `ServiceWorkerRegistration`
 *
 * @example
 * ```ts
 * import { registerServiceWorker } from '@orkestrel/worker/browser'
 *
 * const sw = await registerServiceWorker('/sw.js', { scope: '/' })
 * await sw.update()
 * ```
 */
export async function registerServiceWorker(
	script: string | URL,
	options?: ServiceWorkerOptions,
): Promise<ServiceWorkerHandle> {
	if (options?.signal?.aborted) {
		throw options.signal.reason
	}
	if (!supportsServiceWorker()) {
		throw new Error('navigator.serviceWorker is unavailable in this environment')
	}
	const registerOptions: RegistrationOptions = {
		...(options?.scope !== undefined ? { scope: options.scope } : {}),
		...(options?.type !== undefined ? { type: options.type } : {}),
		...(options?.updateViaCache !== undefined ? { updateViaCache: options.updateViaCache } : {}),
	}
	const registration = await globalThis.navigator.serviceWorker.register(script, registerOptions)
	return {
		registration,
		ready: () => globalThis.navigator.serviceWorker.ready,
		update: () => registration.update(),
		unregister: () => registration.unregister(),
	}
}

/**
 * Narrows an unknown scope value to a {@link ServiceWorkerTarget}.
 *
 * @remarks
 * Refuses a Window scope that exposes `document`, then requires a `location` with string
 * `origin` and `href`, a `clients.claim` function, and `skipWaiting` and `addEventListener`
 * functions. A throwing accessor or a revoked proxy returns `false`.
 *
 * @param value - The candidate scope
 * @returns True if the value satisfies {@link ServiceWorkerTarget}; false otherwise
 *
 * @example
 * ```ts
 * import { isServiceWorkerTarget } from '@orkestrel/worker/browser'
 *
 * isServiceWorkerTarget(globalThis) // true inside a Service Worker, false in a page
 * ```
 */
export function isServiceWorkerTarget(value: unknown): value is ServiceWorkerTarget {
	const outcome = attempt(() => {
		if (typeof value !== 'object' || value === null || Array.isArray(value)) return false
		if ('document' in value) return false
		if (!('location' in value) || !('clients' in value)) return false
		const location: unknown = value.location
		const clients: unknown = value.clients
		return (
			typeof location === 'object' &&
			location !== null &&
			'origin' in location &&
			typeof location.origin === 'string' &&
			'href' in location &&
			typeof location.href === 'string' &&
			typeof clients === 'object' &&
			clients !== null &&
			'claim' in clients &&
			typeof clients.claim === 'function' &&
			'skipWaiting' in value &&
			typeof value.skipWaiting === 'function' &&
			'addEventListener' in value &&
			typeof value.addEventListener === 'function'
		)
	})
	return outcome.success && outcome.value
}

/**
 * Checks whether a response may be written to the {@link serveServiceWorker} cache.
 *
 * @remarks
 * Admits a `200` same-origin `basic` response that was not redirected, carries no `Vary: *`, and
 * carries no `Cache-Control: no-store`. A partial `206`, an `opaque` cross-origin response, and an
 * error response are refused.
 *
 * @param response - The network response, or any value carrying its status, type, redirect flag,
 *   and headers
 * @returns True if the response is storable; false otherwise
 *
 * @example
 * ```ts
 * import { matchesStorableResponse } from '@orkestrel/worker/browser'
 *
 * const response = await fetch('/index.html')
 * matchesStorableResponse(response) // true for a plain same-origin 200
 * ```
 */
export function matchesStorableResponse(
	response: Pick<Response, 'headers' | 'redirected' | 'status' | 'type'>,
): boolean {
	if (response.status !== 200 || response.type !== 'basic' || response.redirected) return false
	const vary = (response.headers.get('vary') ?? '').split(',').map((token) => token.trim())
	const control = (response.headers.get('cache-control') ?? '')
		.split(',')
		.map((token) => token.trim().toLowerCase())
	return !vary.includes('*') && !control.includes('no-store')
}

/**
 * Checks whether {@link serveServiceWorker} leaves a request to the browser without answering it.
 *
 * @remarks
 * Bypasses a request that is not a `GET`, targets another origin, carries a `Range` header, is an
 * `only-if-cached` request outside `same-origin` mode, or fetches the worker script itself
 * (`location.href`) or the asset `source`.
 *
 * @param request - The fetched request, or any value carrying its method, URL, headers, cache
 *   mode, and request mode
 * @param location - The worker script location
 * @param source - The absolute asset-list URL, when one is configured
 * @returns True if the request is bypassed; false otherwise
 *
 * @example
 * ```ts
 * import { matchesServiceWorkerBypass } from '@orkestrel/worker/browser'
 *
 * const location = { origin: 'https://example.com', href: 'https://example.com/sw.js' }
 * matchesServiceWorkerBypass(new Request('https://example.com/sw.js'), location) // true
 * matchesServiceWorkerBypass(new Request('https://example.com/app.js'), location) // false
 * ```
 */
export function matchesServiceWorkerBypass(
	request: Pick<Request, 'cache' | 'headers' | 'method' | 'mode' | 'url'>,
	location: ServiceWorkerTarget['location'],
	source?: string,
): boolean {
	const url = new URL(request.url)
	return (
		request.method !== 'GET' ||
		url.origin !== location.origin ||
		request.headers.has('range') ||
		(request.cache === 'only-if-cached' && request.mode !== 'same-origin') ||
		url.href === location.href ||
		(source !== undefined && url.href === source)
	)
}

/**
 * Resolves the {@link ServiceWorkerStrategy} {@link serveServiceWorker} applies to a request.
 *
 * @remarks
 * Returns the `route` result when it is defined; otherwise `network` for a `navigate` request and
 * `cache` for every other request.
 *
 * @param request - The fetched request
 * @param route - The optional per-request strategy selector
 * @returns The effective strategy
 *
 * @example
 * ```ts
 * import { resolveServiceWorkerStrategy } from '@orkestrel/worker/browser'
 *
 * resolveServiceWorkerStrategy(new Request('https://example.com/app.js')) // 'cache'
 * ```
 */
export function resolveServiceWorkerStrategy(
	request: Request,
	route?: ServeServiceWorkerOptions['route'],
): ServiceWorkerStrategy {
	return (
		route?.(new URL(request.url), request) ?? (request.mode === 'navigate' ? 'network' : 'cache')
	)
}

/**
 * Collects the asset URLs {@link serveServiceWorker} precaches on `install`.
 *
 * @remarks
 * Without `source`, resolves `assets` as given. With `source`, fetches it with `cache: 'reload'`
 * and requires an `ok` response whose JSON body is an array of strings. It returns the absolute
 * URLs of the entries on `location.origin` and drops every other entry. A failed fetch, a non-`ok`
 * status, or a malformed body falls back to `assets`.
 *
 * @param location - The worker script location relative URLs resolve against
 * @param assets - The fallback asset URLs
 * @param source - The absolute asset-list URL, when one is configured
 * @returns A promise resolving the asset URLs to precache
 *
 * @example
 * ```ts
 * import { collectServiceWorkerAssets } from '@orkestrel/worker/browser'
 *
 * const location = { origin: 'https://example.com', href: 'https://example.com/sw.js' }
 * const urls = await collectServiceWorkerAssets(location, ['/index.html'])
 * console.log(urls) // ['/index.html']
 * ```
 */
export function collectServiceWorkerAssets(
	location: ServiceWorkerTarget['location'],
	assets: readonly string[],
	source?: string,
): Promise<readonly string[]> {
	if (source === undefined) return Promise.resolve(assets)
	return fetch(source, { cache: 'reload' })
		.then((response) => {
			if (!response.ok) throw new Error(`asset source answered ${response.status}`)
			return response.json()
		})
		.then((value: unknown) => {
			if (!arrayOf(isString)(value)) throw new Error('asset source is not a string array')
			return value.flatMap((entry) => {
				const resolved = attempt(() => new URL(entry, location.href))
				return resolved.success && resolved.value.origin === location.origin
					? [resolved.value.href]
					: []
			})
		})
		.catch(() => assets)
}
