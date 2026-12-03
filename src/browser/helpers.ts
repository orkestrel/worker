import type { ServiceWorkerHandle, ServiceWorkerOptions, WebReply, WebWorkerPort } from './types.js'
import { attempt, isRecord, isString } from '@orkestrel/contract'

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
 * Rejects immediately when `options.signal` is already aborted or when `navigator.serviceWorker`
 * is unavailable, avoiding silent partial state on insecure origins.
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
		throw options.signal.reason instanceof Error
			? options.signal.reason
			: new Error('Service Worker registration aborted')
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
