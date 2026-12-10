import type { Guard } from '@orkestrel/contract'
import type { EmitterErrorHandler, EmitterHooks } from '@orkestrel/emitter'
import type {
	QueueContext,
	QueueEventMap,
	QueueInterface,
	QueueStoreInterface,
} from '@orkestrel/queue'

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
	/** Posts a message to the other side of the port, optionally transferring ownership of objects. */
	postMessage(message: unknown, transfer?: Transferable[]): void
	/** Registers a listener for each `message` event the port receives. */
	addEventListener(type: 'message', listener: (event: MessageEvent) => void): void
	/** Starts message delivery on a port that queues messages until started. */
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
 * Represents the behavioral contract of `BrowserThread`: a {@link WebThread} that also reports
 * readiness, can be evicted from its pool, and can be destroyed.
 *
 * @remarks
 * `WebThread` stays the foreign observation shape that pools and jobs accept. This interface adds
 * the members `BrowserThread` owns. `evict` marks the thread dead so the owning pool replaces it on
 * the next lease and leaves the worker running. `destroy` is the entity's own teardown: it marks
 * the thread dead, latches `death`, and terminates the underlying Web Worker.
 *
 * @example
 * ```ts
 * import { BrowserThread } from '@orkestrel/worker/browser'
 * import type { BrowserThreadInterface } from '@orkestrel/worker/browser'
 *
 * const thread: BrowserThreadInterface = new BrowserThread(new URL('./worker.js', import.meta.url))
 * const ready = await thread.ready
 * console.log(ready.alive) // true
 * thread.destroy()
 * console.log(thread.alive) // false
 * ```
 */
export interface BrowserThreadInterface extends WebThread {
	/** Resolves with this thread once the worker handle has attached its terminal listeners. */
	readonly ready: Promise<BrowserThreadInterface>
	/** Marks the thread dead so the owning pool replaces it on the next lease. */
	evict(): void
	/** Marks the thread dead, latches `death`, and terminates the underlying Web Worker. */
	destroy(): void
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
 * Configures one {@link BrowserJobInterface} dispatched onto a leased {@link WebThread}.
 *
 * @remarks
 * - `input` — the structured-cloneable payload posted to the worker.
 * - `context` — the queue execution context: `context.id` is the stable queue job id posted as
 *   `job`, and `context.signal` is the per-attempt abort signal.
 * - `result` — narrows the worker's reply value; a reply that fails the guard rejects the job.
 * - `transfer` — the `Transferable` handles moved zero-copy with the `run` message. Default: none.
 * - `grace` — the milliseconds an aborted job waits for the worker's cooperative reply before
 *   terminating it. It must be a safe integer in `0..2_147_483_647`. Default: `0`, which
 *   terminates at once.
 *
 * `input` accepts any value, `undefined` included. The job resolves `context`, `result`,
 * `transfer`, and `grace` through `resolveOptions` and `resolveOptionFields`, and a bag or field
 * that fails (`options` not a plain object, a missing or malformed `context` or `result`, a
 * `grace` outside the safe-integer range `0..2_147_483_647`) is refused with a `ContractError`.
 *
 * @typeParam TResult - The guarded reply type resolved by the job's `promise`
 *
 * @example
 * ```ts
 * import type { BrowserJobOptions } from '@orkestrel/worker/browser'
 *
 * const options: BrowserJobOptions<number> = {
 * 	input: 21,
 * 	context: { id: 'job-1', signal: new AbortController().signal },
 * 	result: (value): value is number => typeof value === 'number',
 * }
 * ```
 */
export interface BrowserJobOptions<TResult> {
	readonly input: unknown
	readonly context: QueueContext
	readonly result: Guard<TResult>
	readonly transfer?: readonly Transferable[]
	readonly grace?: number
}

/**
 * Represents one dispatched Web Worker job whose `promise` settles with the guarded reply.
 *
 * @remarks
 * The behavioral contract of `BrowserJob`: construction dispatches the job onto the leased
 * {@link WebThread} at once, and `promise` settles exactly once with the narrowed reply or with
 * the failure, abort, or protocol-corruption cause.
 *
 * @typeParam TResult - The guarded reply type resolved by `promise`
 *
 * @example
 * ```ts
 * import { BrowserJob, createBrowserThread } from '@orkestrel/worker/browser'
 *
 * const thread = await createBrowserThread(new URL('./double.js', import.meta.url))
 * const job = new BrowserJob(thread, {
 * 	input: 21,
 * 	context: { id: 'job-1', signal: new AbortController().signal },
 * 	result: (value): value is number => typeof value === 'number',
 * })
 * console.log(await job.promise) // 42
 * thread.worker.terminate()
 * ```
 */
export interface BrowserJobInterface<TResult> {
	/** Resolves with the narrowed reply or rejects with the failure or cancellation cause. */
	readonly promise: Promise<TResult>
}

/**
 * Configures {@link createWebWorker} — a queued, pooled worker backed by browser module Web Workers.
 *
 * @remarks
 * Composes core `createWorker` with pooled `Worker` instances and structured-clone boundary
 * guards. Optional `transfer` returns `Transferable` handles moved zero-copy to the worker on
 * dispatch. Optional `grace` is the milliseconds an aborted job waits for the worker to answer
 * the cooperative abort before terminating it; a worker that answers in time stays pooled. It
 * must be a safe integer in `0..2_147_483_647`. Default: `0`, which terminates at once.
 *
 * The entity resolves the bag through `resolveOptions` and `resolveOptionFields`: an `options`
 * value that is not a plain object, or a field that fails its check (`script`, `input`, `result`,
 * `transfer`, or a `grace` outside the safe-integer range `0..2_147_483_647`), is refused with a
 * `ContractError`.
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
	readonly grace?: number
	readonly store?: QueueStoreInterface<TInput>
}

/**
 * Represents the composition entity behind {@link createWebWorker}: queued, pooled module Web
 * Workers built from one {@link WebWorkerOptions} bag.
 *
 * @remarks
 * The behavioral contract of `WebWorker`: construction captures and validates the options, and
 * `build` composes the core worker over pooled `BrowserThread` instances. Each `build` call
 * returns an independent queue and pool, and the caller owns its `destroy`.
 *
 * @typeParam TInput - The structured-cloneable input payload
 * @typeParam TResult - The guarded reply payload
 *
 * @example
 * ```ts
 * import { WebWorker } from '@orkestrel/worker/browser'
 *
 * const entity = new WebWorker({
 * 	script: new URL('./double.js', import.meta.url),
 * 	input: (value): value is number => typeof value === 'number',
 * 	result: (value): value is number => typeof value === 'number',
 * })
 * const queue = entity.build()
 * await queue.destroy()
 * ```
 */
export interface WebWorkerInterface<TInput, TResult> {
	/**
	 * Builds the queue backed by pooled module Web Workers.
	 *
	 * @returns A `QueueInterface` dispatching jobs across pooled browser Web Workers
	 * @throws Error Thrown when the underlying queue or pool refuses the captured options
	 */
	build(): QueueInterface<TInput, TResult>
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
	/** Resolves with the registration once a Service Worker is active. */
	ready(): Promise<ServiceWorkerRegistration>
	/** Checks the script for a new version and resolves with the registration. */
	update(): Promise<ServiceWorkerRegistration>
	/** Unregisters the Service Worker and resolves with whether a registration was removed. */
	unregister(): Promise<boolean>
}

/**
 * Names the fetch strategy {@link serveServiceWorker} applies to one same-origin `GET` request.
 *
 * @remarks
 * - `cache` — answers from the versioned cache and fetches and stores on a miss.
 * - `network` — fetches and stores, then falls back to the cache, then to the navigation `shell`.
 * - `revalidate` — answers from the cache at once and refreshes the entry in the background; a
 *   miss behaves as `network`.
 * - `bypass` — leaves the request to the browser without calling `respondWith`.
 *
 * @example
 * ```ts
 * import type { ServiceWorkerStrategy } from '@orkestrel/worker/browser'
 *
 * const strategy: ServiceWorkerStrategy = 'revalidate'
 * ```
 */
export type ServiceWorkerStrategy = 'cache' | 'network' | 'revalidate' | 'bypass'

/**
 * Names the versioned Cache Storage entry {@link serveServiceWorker} owns.
 *
 * @remarks
 * The cache key is `${name}-${version}`. On `activate`, every cache key that starts with
 * `${name}-` and differs from the current key is deleted, and caches under other names are left
 * untouched.
 *
 * @example
 * ```ts
 * import type { ServiceWorkerCacheOptions } from '@orkestrel/worker/browser'
 *
 * const cache: ServiceWorkerCacheOptions = { name: 'app', version: '1.0.0' }
 * ```
 */
export interface ServiceWorkerCacheOptions {
	readonly name: string
	readonly version: string
}

/**
 * Represents the structural `install` or `activate` event {@link serveServiceWorker} extends.
 *
 * @remarks
 * Mirrors the `waitUntil` member of the Service Worker `ExtendableEvent`, so the real event and a
 * test recorder both satisfy it.
 *
 * @example
 * ```ts
 * import type { ServiceWorkerLifecycleEvent } from '@orkestrel/worker/browser'
 *
 * const pending: Promise<unknown>[] = []
 * const event: ServiceWorkerLifecycleEvent = { waitUntil: (promise) => void pending.push(promise) }
 * ```
 */
export interface ServiceWorkerLifecycleEvent {
	/** Extends the event lifetime until the given promise settles. */
	waitUntil(promise: Promise<unknown>): void
}

/**
 * Represents the structural `fetch` event {@link serveServiceWorker} answers.
 *
 * @remarks
 * Mirrors the `request`, `respondWith`, and `waitUntil` members of the Service Worker
 * `FetchEvent`, so the real event and a test recorder both satisfy it.
 *
 * @example
 * ```ts
 * import type { ServiceWorkerFetchEvent } from '@orkestrel/worker/browser'
 *
 * const event: ServiceWorkerFetchEvent = {
 * 	request: new Request('/index.html'),
 * 	respondWith: (response) => void response,
 * 	waitUntil: (promise) => void promise,
 * }
 * ```
 */
export interface ServiceWorkerFetchEvent extends ServiceWorkerLifecycleEvent {
	readonly request: Request
	/** Answers the request with the given response or the promise of one. */
	respondWith(response: Response | Promise<Response>): void
}

/**
 * Represents the Service Worker global scope {@link serveServiceWorker} registers its listeners on.
 *
 * @remarks
 * A structural subset of `ServiceWorkerGlobalScope`: `location` is the worker script URL,
 * `clients.claim` and `skipWaiting` apply the `immediate` option, and `addEventListener` receives
 * the `install`, `activate`, and `fetch` listeners. A Window scope, which exposes `document`, never
 * satisfies it.
 *
 * @example
 * ```ts
 * import type { ServiceWorkerTarget } from '@orkestrel/worker/browser'
 *
 * const target: ServiceWorkerTarget = {
 * 	location: { origin: 'https://example.com', href: 'https://example.com/sw.js' },
 * 	clients: { claim: () => Promise.resolve() },
 * 	skipWaiting: () => Promise.resolve(),
 * 	addEventListener: () => undefined,
 * }
 * ```
 */
export interface ServiceWorkerTarget {
	readonly location: { readonly origin: string; readonly href: string }
	readonly clients: { claim(): Promise<void> }
	/** Activates the installed worker without waiting for open clients to close. */
	skipWaiting(): Promise<void>
	/** Registers a listener for the `install`, `activate`, or `fetch` event. */
	addEventListener(
		type: 'install' | 'activate',
		listener: (event: ServiceWorkerLifecycleEvent) => void,
	): void
	addEventListener(type: 'fetch', listener: (event: ServiceWorkerFetchEvent) => void): void
}

/**
 * Configures {@link serveServiceWorker} — the offline cache handler registered inside a Service
 * Worker script.
 *
 * @remarks
 * - `cache` — the versioned cache name; see {@link ServiceWorkerCacheOptions}.
 * - `assets` — the URLs precached on `install`, and the fallback list when `source` fails.
 * - `source` — a JSON array of asset URLs fetched on `install`; entries on another origin are
 *   dropped, and a failed fetch or a malformed body falls back to `assets`.
 * - `shell` — the cached page a failed `navigate` request falls back to under `network`.
 * - `immediate` — if `true`, calls `skipWaiting` on `install` and `clients.claim` on `activate`;
 *   if `false`, the new worker waits for the browser's own activation. Default: `false`.
 * - `route` — picks the {@link ServiceWorkerStrategy} for a request; `undefined` selects
 *   `network` for navigations and `cache` otherwise.
 * - `target` — the scope listeners attach to. Default: `globalThis`.
 *
 * Relative URLs resolve against `target.location.href`.
 *
 * @example
 * ```ts
 * import type { ServeServiceWorkerOptions } from '@orkestrel/worker/browser'
 *
 * const options: ServeServiceWorkerOptions = {
 * 	cache: { name: 'app', version: '1.0.0' },
 * 	assets: ['/', '/index.html'],
 * 	shell: '/index.html',
 * }
 * ```
 */
export interface ServeServiceWorkerOptions {
	readonly cache: ServiceWorkerCacheOptions
	readonly assets?: readonly string[]
	readonly source?: string | URL
	readonly shell?: string
	readonly immediate?: boolean
	readonly route?: (url: URL, request: Request) => ServiceWorkerStrategy | undefined
	readonly target?: ServiceWorkerTarget
}
