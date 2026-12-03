import type {
	ServeServiceWorkerOptions,
	ServeWebWorkerOptions,
	ServiceWorkerFetchEvent,
	ServiceWorkerStrategy,
} from './types.js'
import {
	arrayOf,
	attempt,
	isBoolean,
	isFunction,
	isNonEmptyString,
	isRecord,
	isString,
} from '@orkestrel/contract'
import {
	collectServiceWorkerAssets,
	isServiceWorkerTarget,
	isWebWorkerPort,
	matchesServiceWorkerBypass,
	matchesStorableResponse,
	resolveServiceWorkerStrategy,
} from './helpers.js'

/**
 * Registers the browser worker-side run and abort protocol on a module Web Worker scope or port.
 *
 * @remarks
 * Reads `options.port` or falls back to `globalThis` when running inside a Dedicated Worker scope
 * (a safe no-op on Window main threads or Node where `'document'` or worker messaging differs).
 * Validates every inbound envelope with non-throwing guards, executes `handler(value, context)`,
 * and transfers result buffers when `options.transfer` returns handles.
 *
 * @typeParam TInput - The input type narrowed by `options.input`
 * @typeParam TResult - The resolved output type passed back in `{ id, ok: true, value }`
 * @param options - Guard, handler, optional reply transfer selector, and optional test port
 *
 * @example
 * ```ts
 * import { serveWebWorker } from '@orkestrel/worker/browser'
 *
 * serveWebWorker<number, number>({
 * 	input: (value): value is number => typeof value === 'number',
 * 	handler: (value) => value * 2,
 * })
 * ```
 */
export function serveWebWorker<TInput, TResult>(
	options: ServeWebWorkerOptions<TInput, TResult>,
): void {
	const candidate: unknown = options.port ?? globalThis
	if (!isWebWorkerPort(candidate)) return
	const port = candidate
	if ('start' in port && typeof port.start === 'function') {
		port.start()
	}
	const input = options.input
	const handler = options.handler
	const transfer = options.transfer
	const active = new Map<string, AbortController>()

	port.addEventListener('message', (event: MessageEvent) => {
		const envelope = attempt(() => {
			const raw: unknown = event.data
			if (typeof raw === 'object' && raw !== null && !Array.isArray(raw)) {
				const command = 'command' in raw ? raw.command : undefined
				const correlation = 'id' in raw ? raw.id : undefined
				const job = 'job' in raw ? raw.job : undefined
				const carried = 'input' in raw
				const payload = carried ? raw.input : undefined
				return { command, correlation, job, carried, payload }
			}
			return undefined
		})
		if (!envelope.success || envelope.value === undefined) return
		const { command, correlation, job, carried, payload } = envelope.value
		if (typeof correlation !== 'string') return
		const id = correlation
		if (command === 'abort') {
			const pending = active.get(id)
			if (pending !== undefined) {
				active.delete(id)
				pending.abort()
			}
			return
		}
		if (command !== 'run' || typeof job !== 'string' || !carried) return
		if (active.has(id)) return
		const entry = job
		const controller = new AbortController()
		active.set(id, controller)

		void Promise.resolve()
			.then(() => {
				if (!input(payload)) {
					throw new Error('input did not satisfy input guard')
				}
				return handler(payload, { id: entry, signal: controller.signal })
			})
			.then((result) => {
				active.delete(id)
				const list = transfer === undefined ? [] : [...transfer(result)]
				port.postMessage({ id, ok: true, value: result }, list)
			})
			.catch((error: unknown) => {
				active.delete(id)
				const description = attempt(() => (error instanceof Error ? error.message : String(error)))
				const message = description.success ? description.value : 'web worker operation failed'
				try {
					port.postMessage({ id, ok: false, error: message })
				} catch {
					// Ignore secondary transfer failures cleanly.
				}
			})
	})
}

/**
 * Answers one Service Worker `fetch` event from the versioned cache and the network under a
 * strategy.
 *
 * @remarks
 * - `cache` — returns the cached match; on a miss, fetches and stores.
 * - `network` — fetches and stores; when the fetch rejects, returns the cached match, then the
 *   cached `shell` for a `navigate` request, then `Response.error()`.
 * - `revalidate` — returns the cached match and refreshes it under `event.waitUntil`; a miss
 *   behaves as `network`.
 * - `bypass` — returns the plain `fetch(event.request)`.
 *
 * A store writes a clone of the network response under `event.waitUntil` only when
 * {@link matchesStorableResponse} admits it, so the page receives the response as the network sent
 * it, headers included. A failed store is ignored. Matches read only the cache named `cache`.
 *
 * @param event - The `fetch` event to answer
 * @param strategy - The strategy to apply
 * @param cache - The Cache Storage key to read and write
 * @param shell - The absolute URL of the cached navigation fallback page
 * @returns A promise resolving the response for `event.respondWith`
 *
 * @example
 * ```ts
 * import { respondServiceWorker } from '@orkestrel/worker/browser'
 *
 * const event = {
 * 	request: new Request('/index.html'),
 * 	respondWith: (response: Response | Promise<Response>) => void response,
 * 	waitUntil: (promise: Promise<unknown>) => void promise,
 * }
 * const response = await respondServiceWorker(event, 'network', 'app-1.0.0')
 * console.log(response.status) // 200 while online
 * ```
 */
export async function respondServiceWorker(
	event: ServiceWorkerFetchEvent,
	strategy: ServiceWorkerStrategy,
	cache: string,
	shell?: string,
): Promise<Response> {
	const request = event.request
	if (strategy === 'bypass') return fetch(request)
	const storage = await caches.open(cache)
	const hit = strategy === 'network' ? undefined : await storage.match(request)
	if (hit !== undefined && strategy === 'cache') return hit
	const network = fetch(request).then((response) => {
		if (matchesStorableResponse(response)) {
			event.waitUntil(storage.put(request, response.clone()).catch(() => undefined))
		}
		return response
	})
	if (hit !== undefined) {
		event.waitUntil(
			network.then(
				() => undefined,
				() => undefined,
			),
		)
		return hit
	}
	if (strategy === 'cache') return network
	return network.catch(() =>
		storage
			.match(request)
			.then(
				(cached) =>
					cached ??
					(shell !== undefined && request.mode === 'navigate'
						? storage.match(shell).then((page) => page ?? Response.error())
						: Response.error()),
			),
	)
}

/**
 * Registers the offline cache lifecycle and fetch strategies on a Service Worker scope.
 *
 * @remarks
 * Validates `options` first and throws an `Error` for an empty `cache.name` or `cache.version`, a
 * non-string `assets` entry, a `source` that is neither a string nor a `URL`, a non-string
 * `shell`, a non-boolean `immediate`, or a non-function `route`. It then reads `options.target`
 * or `globalThis` and returns without registering anything when that scope is not a
 * {@link ServiceWorkerTarget}, so a page or a Dedicated Worker can import the module safely.
 *
 * - `install` precaches the {@link collectServiceWorkerAssets} result into `${name}-${version}`
 *   with `cache: 'reload'` requests, then calls `skipWaiting` when `immediate` is `true`.
 * - `activate` deletes every other cache whose key starts with `${name}-`, then calls
 *   `clients.claim` when `immediate` is `true`.
 * - `fetch` leaves a request that {@link matchesServiceWorkerBypass} admits, or whose
 *   {@link resolveServiceWorkerStrategy} result is `bypass`, to the browser, and answers every
 *   other request through {@link respondServiceWorker}.
 *
 * @param options - The versioned cache, asset list or source, shell, activation switch, route,
 *   and optional target scope (see {@link ServeServiceWorkerOptions})
 *
 * @example
 * ```ts
 * // sw.ts — a Service Worker script
 * import { serveServiceWorker } from '@orkestrel/worker/browser'
 *
 * serveServiceWorker({
 * 	cache: { name: 'app', version: '1.0.0' },
 * 	source: '/sw-assets.json',
 * 	assets: ['/', '/index.html'],
 * 	shell: '/index.html',
 * 	immediate: true,
 * })
 * ```
 */
export function serveServiceWorker(options: ServeServiceWorkerOptions): void {
	const cache: unknown = options.cache
	const name: unknown = isRecord(cache) ? cache.name : undefined
	const version: unknown = isRecord(cache) ? cache.version : undefined
	const assets: unknown = options.assets
	const source: unknown = options.source
	const shell: unknown = options.shell
	const immediate: unknown = options.immediate
	const route = options.route
	const candidate: unknown = options.target ?? globalThis
	if (!isNonEmptyString(name) || !isNonEmptyString(version)) {
		throw new Error('serveServiceWorker requires cache.name and cache.version as non-empty strings')
	}
	if (assets !== undefined && !arrayOf(isString)(assets)) {
		throw new Error('serveServiceWorker requires assets as an array of strings')
	}
	if (source !== undefined && !isString(source) && !(source instanceof URL)) {
		throw new Error('serveServiceWorker requires source as a string or a URL')
	}
	if (shell !== undefined && !isString(shell)) {
		throw new Error('serveServiceWorker requires shell as a string')
	}
	if (immediate !== undefined && !isBoolean(immediate)) {
		throw new Error('serveServiceWorker requires immediate as a boolean')
	}
	if (route !== undefined && !isFunction(route)) {
		throw new Error('serveServiceWorker requires route as a function')
	}
	if (!isServiceWorkerTarget(candidate)) return
	const target = candidate
	const key = `${name}-${version}`
	const prefix = `${name}-`
	const list = assets ?? []
	const manifest = source === undefined ? undefined : new URL(source, target.location.href).href
	const page = shell === undefined ? undefined : new URL(shell, target.location.href).href
	const eager = immediate === true

	target.addEventListener('install', (event) => {
		event.waitUntil(
			collectServiceWorkerAssets(target.location, list, manifest)
				.then((urls) =>
					caches
						.open(key)
						.then((storage) =>
							storage.addAll(
								[...new Set(urls.map((url) => new URL(url, target.location.href).href))].map(
									(href) => new Request(href, { cache: 'reload' }),
								),
							),
						),
				)
				.then(() => (eager ? target.skipWaiting() : undefined)),
		)
	})
	target.addEventListener('activate', (event) => {
		event.waitUntil(
			caches
				.keys()
				.then((keys) =>
					Promise.all(
						keys
							.filter((entry) => entry.startsWith(prefix) && entry !== key)
							.map((entry) => caches.delete(entry)),
					),
				)
				.then(() => (eager ? target.clients.claim() : undefined)),
		)
	})
	target.addEventListener('fetch', (event) => {
		const request = event.request
		if (matchesServiceWorkerBypass(request, target.location, manifest)) return
		const strategy = resolveServiceWorkerStrategy(request, route)
		if (strategy === 'bypass') return
		event.respondWith(respondServiceWorker(event, strategy, key, page))
	})
}
