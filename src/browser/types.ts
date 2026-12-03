import type { Guard } from '@orkestrel/contract'
import type { EmitterErrorHandler, EmitterHooks } from '@orkestrel/emitter'
import type { QueueContext, QueueEventMap, QueueStoreInterface } from '@orkestrel/queue'

/**
 * Represents a worker-to-main reply envelope in the browser Web Worker wire protocol.
 *
 * @remarks
 * Discriminated on `ok`: `true` carries the opaque `value` narrowed at the boundary by the
 * `result` guard with no assertion; `false` carries a failure `error` description.
 *
 * @example
 * ```ts
 * import type { WebReply } from '@orkestrel/worker/browser'
 *
 * const reply: WebReply = { id: 'job-1', ok: true, value: 42 }
 * ```
 */
export type WebReply =
	| { readonly id: string; readonly ok: true; readonly value: unknown }
	| { readonly id: string; readonly ok: false; readonly error: string }

/**
 * Represents a message port or dedicated worker global scope accepted by {@link serveWebWorker}.
 *
 * @remarks
 * Abstracts the browser worker global messaging pair (`addEventListener` and `postMessage`)
 * without requiring a Window DOM signature or type assertions.
 *
 * @example
 * ```ts
 * import type { WebWorkerPort } from '@orkestrel/worker/browser'
 *
 * const channel = new MessageChannel()
 * const port: WebWorkerPort = channel.port1
 * ```
 */
export interface WebWorkerPort {
	postMessage(message: unknown, transfer?: Transferable[]): void
	addEventListener(type: 'message', listener: (event: MessageEvent) => void): void
	start?(): void
}

/**
 * Represents a worker module path, URL, or bundler factory accepted by {@link createBrowserThread} and {@link createWebWorker}.
 *
 * @remarks
 * Allows callers using Vite, Rollup, or Webpack to pass `() => new Worker(new URL('./worker.ts', import.meta.url), { type: 'module' })` directly alongside plain string or `URL` specifiers.
 *
 * @example
 * ```ts
 * import type { WebWorkerScript } from '@orkestrel/worker/browser'
 *
 * const script: WebWorkerScript = () =>
 * 	new Worker(new URL('./worker.js', import.meta.url), { type: 'module' })
 * ```
 */
export type WebWorkerScript = string | URL | (() => Worker)

/**
 * Represents a live module Web Worker plus its latched terminal liveness state.
 *
 * @remarks
 * Mirrors `NodeThread` for the browser face: `alive` starts `true` and flips to `false` on
 * worker `error`, `messageerror`, or abort eviction, while `death` latches the first terminal
 * event so any dispatch arriving afterward fails immediately instead of dangling.
 *
 * @example
 * ```ts
 * import { createBrowserThread } from '@orkestrel/worker/browser'
 *
 * const thread = await createBrowserThread(new URL('./worker.js', import.meta.url))
 * console.log(thread.alive)
 * thread.worker.terminate()
 * ```
 */
export interface WebThread {
	readonly worker: Worker
	readonly alive: boolean
	readonly death: Error | undefined
}

/**
 * Configures {@link createBrowserThread} when starting one browser module Web Worker.
 *
 * @remarks
 * Maps directly to the `name` option of the platform `Worker` constructor; the worker is always
 * created with `{ type: 'module' }`.
 *
 * @example
 * ```ts
 * import type { BrowserThreadOptions } from '@orkestrel/worker/browser'
 *
 * const options: BrowserThreadOptions = { name: 'pdf-render' }
 * ```
 */
export interface BrowserThreadOptions {
	readonly name?: string
}

/**
 * Configures {@link createWebWorker} — a queued, pooled worker backed by browser module Web Workers.
 *
 * @remarks
 * Composes core `createWorker` with pooled `Worker` instances and structured-clone boundary
 * guards. Optional `transfer` returns `Transferable` handles moved zero-copy to the worker on
 * dispatch.
 *
 * @typeParam TInput - The structured-cloneable input payload inferred from `input`
 * @typeParam TResult - The narrowed reply type inferred from `result`
 *
 * @example
 * ```ts
 * import type { WebWorkerOptions } from '@orkestrel/worker/browser'
 *
 * const options: WebWorkerOptions<number, number> = {
 * 	script: new URL('./double.js', import.meta.url),
 * 	input: (value): value is number => typeof value === 'number',
 * 	result: (value): value is number => typeof value === 'number',
 * }
 * ```
 */
export interface WebWorkerOptions<TInput, TResult> {
	readonly on?: EmitterHooks<QueueEventMap<TResult>>
	readonly error?: EmitterErrorHandler
	readonly script: WebWorkerScript
	readonly name?: string
	readonly input: Guard<TInput>
	readonly result: Guard<TResult>
	readonly transfer?: (input: TInput) => readonly Transferable[]
	readonly concurrency?: number
	readonly retries?: number
	readonly timeout?: number
	readonly store?: QueueStoreInterface<TInput>
}

/**
 * Configures {@link serveWebWorker} — the worker-side handler registered inside a browser Web Worker.
 *
 * @remarks
 * Narrows inbound messages with `input`, executes `handler(value, context)`, and posts structured
 * or zero-copy transferred replies when `transfer` returns transferable handles from the result.
 *
 * @typeParam TInput - The narrowed inbound work payload inferred from `input`
 * @typeParam TResult - The value resolved by `handler`
 *
 * @example
 * ```ts
 * import type { ServeWebWorkerOptions } from '@orkestrel/worker/browser'
 *
 * const options: ServeWebWorkerOptions<number, number> = {
 * 	input: (value): value is number => typeof value === 'number',
 * 	handler: (value) => value * 2,
 * }
 * ```
 */
export interface ServeWebWorkerOptions<TInput, TResult> {
	readonly input: Guard<TInput>
	readonly handler: (input: TInput, context: QueueContext) => Promise<TResult> | TResult
	readonly transfer?: (result: TResult) => readonly Transferable[]
	readonly port?: WebWorkerPort
}

/**
 * Configures {@link registerServiceWorker} when registering an offline Service Worker script.
 *
 * @remarks
 * Surfaces platform registration options (`scope`, `type`, `updateViaCache`) alongside an
 * optional pre-registration `AbortSignal` check.
 *
 * @example
 * ```ts
 * import type { ServiceWorkerOptions } from '@orkestrel/worker/browser'
 *
 * const options: ServiceWorkerOptions = { scope: '/', type: 'module' }
 * ```
 */
export interface ServiceWorkerOptions {
	readonly scope?: string
	readonly type?: WorkerType
	readonly updateViaCache?: ServiceWorkerUpdateViaCache
	readonly signal?: AbortSignal
}

/**
 * Represents a registered Service Worker lifecycle handle returned by {@link registerServiceWorker}.
 *
 * @remarks
 * Exposes the underlying `ServiceWorkerRegistration` alongside bound `ready`, `update`, and
 * `unregister` lifecycle operations.
 *
 * @example
 * ```ts
 * import { registerServiceWorker } from '@orkestrel/worker/browser'
 *
 * const handle = await registerServiceWorker('/sw.js')
 * await handle.unregister()
 * ```
 */
export interface ServiceWorkerHandle {
	readonly registration: ServiceWorkerRegistration
	ready(): Promise<ServiceWorkerRegistration>
	update(): Promise<ServiceWorkerRegistration>
	unregister(): Promise<boolean>
}
