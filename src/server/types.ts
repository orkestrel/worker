import type { EmitterErrorHandler, EmitterHooks } from '@orkestrel/emitter'
import type { Guard } from '@orkestrel/contract'
import type {
	QueueContext,
	QueueEventMap,
	QueueInterface,
	QueueStoreInterface,
} from '@orkestrel/queue'
import type { Worker as ThreadWorker } from 'node:worker_threads'

/**
 * Represents a thread→main reply envelope — a success carrying an opaque `value`, or a failure with a
 * message — the reply half of the wire protocol `createNodeWorker` posts and `serveWorker`
 * answers.
 *
 * @remarks
 * A reply is a discriminated union on `ok`: a
 * `true` carries any opaque `value` (narrowed at the boundary by the `result` guard,
 * with no `as`); a `false` carries a string `error`. The worker-side `serve.ts` cannot import
 * this because it loads as raw source in a spawned thread, and posts the same
 * shape structurally. The `id` ties a reply to its job: id-less / foreign-id chatter is ignored,
 * while a matching-id malformed envelope taints the thread and causes dispatch to terminate it.
 */
export type Reply =
	| { readonly id: string; readonly ok: true; readonly value: unknown }
	| { readonly id: string; readonly ok: false; readonly error: string }

/**
 * Represents a live worker thread plus its latched liveness state — the pooled resource a
 * {@link createNodeWorker} leases per job.
 *
 * @remarks
 * `alive` starts `true` and flips to `false` when the thread `error`s, reports a
 * `messageerror`, exits, or is evicted on abort; the pool's `validate` reads
 * `alive && worker.threadId > 0`, so a
 * dead thread is destroyed and replaced rather than reused. `death` latches the first
 * terminal event (`error` / `messageerror`, or a synthesized error on `exit`) — the death-signal
 * record a {@link Job} checks at construction, so a job dispatched after the thread died (its
 * death events already fired and will never fire again) rejects immediately instead of
 * awaiting events that already happened. A thread can become terminal before the readiness
 * promise continuation attaches dispatch listeners; the latch is what makes that ordering
 * safe. `worker` is the underlying
 * `node:worker_threads` thread (its `postMessage` / `terminate` drive the protocol).
 *
 * A dispatch marks a thread dead for a `NodeThread` this package produced, through
 * {@link createThread} or a {@link createNodeWorker} pool. A foreign implementation of this
 * interface owns flipping its own `alive` when its `worker` is terminated: an abort or a
 * `messageerror` terminates the supplied `worker` and rejects the job, and leaves the
 * implementer's `alive` and `death` exactly as the implementer reports them.
 */
export interface NodeThread {
	readonly worker: ThreadWorker
	readonly alive: boolean
	readonly death: Error | undefined
}

/**
 * Represents the behavioral contract of `Thread`: a {@link NodeThread} that also reports
 * readiness and can be evicted from its pool.
 *
 * @remarks
 * `NodeThread` stays the foreign observation shape that pools and jobs accept. This interface adds
 * the members `Thread` owns. `ready` resolves once the worker thread is online and rejects when
 * the thread errors or exits before coming online. `evict` marks the thread dead so the owning
 * pool replaces it on the next lease and leaves the worker running; terminate `worker` to stop it.
 *
 * @example
 * ```ts
 * import { Thread } from '@orkestrel/worker/server'
 * import type { ThreadInterface } from '@orkestrel/worker/server'
 *
 * const thread: ThreadInterface = new Thread(new URL('./double.js', import.meta.url))
 * const ready = await thread.ready
 * console.log(ready.alive) // true
 * thread.evict()
 * console.log(thread.alive) // false
 * await thread.worker.terminate()
 * ```
 */
export interface ThreadInterface extends NodeThread {
	/** Resolves with this thread once it is online, or rejects when it fails to start. */
	readonly ready: Promise<ThreadInterface>
	/** Marks the thread dead so the owning pool replaces it on the next lease. */
	evict(): void
}

/**
 * Configures one {@link NodeThread} spawned over `node:worker_threads`.
 *
 * @remarks
 * - `workerData` — opaque data cloned to the thread at spawn; the key mirrors the
 *   `node:worker_threads` `Worker` constructor option of the same name, and the thread reads it
 *   back from `node:worker_threads`. It must be structured-cloneable. Default: none.
 *
 * The thread resolves the bag through `resolveOptions` and `resolveOptionFields`: an `options`
 * value that is not a plain object, or a key other than the declared `workerData`, is refused with
 * a `ContractError`.
 *
 * @example
 * ```ts
 * import type { ThreadOptions } from '@orkestrel/worker/server'
 *
 * const options: ThreadOptions = { workerData: { scale: 2 } }
 * ```
 */
export interface ThreadOptions {
	readonly workerData?: unknown
}

/**
 * Configures one {@link JobInterface} dispatched onto a leased {@link NodeThread}.
 *
 * @remarks
 * - `input` — the structured-cloneable payload posted to the thread.
 * - `context` — the queue execution context: `context.id` is the stable queue job id posted as
 *   `job`, and `context.signal` is the per-attempt abort signal.
 * - `result` — narrows the thread's reply value; a reply that fails the guard rejects the job.
 * - `grace` — the milliseconds an aborted job waits for the thread's cooperative reply before
 *   terminating it. It must be a safe integer in `0..2_147_483_647`. Default: `0`, which
 *   terminates at once.
 *
 * `input` accepts any value, `undefined` included. The job resolves `context`, `result`, and
 * `grace` through `resolveOptions` and `resolveOptionFields`, and a bag or field that fails
 * (`options` not a plain object, a missing or malformed `context` or `result`, a `grace` outside
 * the safe-integer range `0..2_147_483_647`) is refused with a `ContractError`.
 *
 * @typeParam TResult - The narrowed reply type resolved by the job's `promise`
 *
 * @example
 * ```ts
 * import type { JobOptions } from '@orkestrel/worker/server'
 *
 * const options: JobOptions<number> = {
 * 	input: 21,
 * 	context: { id: 'job-1', signal: new AbortController().signal },
 * 	result: (value): value is number => typeof value === 'number',
 * }
 * ```
 */
export interface JobOptions<TResult> {
	readonly input: unknown
	readonly context: QueueContext
	readonly result: Guard<TResult>
	readonly grace?: number
}

/**
 * Represents one dispatched worker-thread job whose `promise` settles with the narrowed reply.
 *
 * @remarks
 * The behavioral contract of `Job`: construction dispatches the job onto the leased
 * {@link NodeThread} at once, and `promise` settles exactly once with the narrowed reply or with
 * the failure, abort, thread death, or protocol-corruption cause.
 *
 * @typeParam TResult - The narrowed reply type resolved by `promise`
 *
 * @example
 * ```ts
 * import { createThread, Job } from '@orkestrel/worker/server'
 *
 * const thread = await createThread(new URL('./double.js', import.meta.url))
 * const job = new Job(thread, {
 * 	input: 21,
 * 	context: { id: 'job-1', signal: new AbortController().signal },
 * 	result: (value): value is number => typeof value === 'number',
 * })
 * console.log(await job.promise) // 42
 * await thread.worker.terminate()
 * ```
 */
export interface JobInterface<TResult> {
	/** Resolves with the narrowed reply or rejects with the failure or cancellation cause. */
	readonly promise: Promise<TResult>
}

/**
 * Configures `createNodeWorker` — a CPU-parallel worker over `node:worker_threads`.
 *
 * @remarks
 * - `script` — the worker module each pooled thread runs; its module must call
 *   `serveWorker(...)`. Raw TypeScript is unflagged on Node 22.18+ and Node 23.6+;
 *   Node 22.12–22.17 and Node 23.0–23.5 require `--experimental-strip-types`. A built
 *   `.js` / `.mjs` script is an alternative across supported Node versions.
 * - `input` — narrows the work payload before it crosses the structured-clone boundary
 *   (fail-fast) and supplies the `TInput` inference, so call sites need no type argument.
 * - `result` — narrows every reply value coming back from a thread; an invalid reply
 *   rejects the job. This is the zero-`as` type bridge — `TResult` is inferred from it.
 * - `workerData` — opaque data cloned to every thread at spawn; the key mirrors the
 *   `node:worker_threads` `Worker` constructor option of the same name, and the thread reads
 *   it back from `node:worker_threads`. It must be structured-cloneable.
 * - `concurrency` — the maximum jobs in flight at once; the thread pool's `max` matches
 *   it, so at most this many threads exist. It must be a positive safe integer, as
 *   validated by the underlying queue. Default: 1.
 * - `retries` — the default extra attempts per job on failure / timeout. Default: 0.
 * - `timeout` — the default per-attempt deadline in milliseconds. Default: no per-attempt
 *   deadline.
 * - `grace` — the milliseconds an aborted or timed-out job waits for its thread to answer the
 *   cooperative abort before terminating it. A thread that answers in time stays pooled for the
 *   next job. It must be a safe integer in `0..2_147_483_647`. Default: `0`, which terminates at
 *   once.
 * - `store` — durable backing for outstanding jobs (survives a restart; `restore()`
 *   re-runs them).
 * - `on` — the reserved {@link EmitterHooks} key: initial listeners for the worker's
 *   {@link QueueEventMap} (the job lifecycle it surfaces from its underlying queue), wired
 *   at construction. A thread worker takes the same hooks as the core worker.
 * - `error` — the emitter's listener-error handler; a listener throw routes
 *   here, not to a domain event.
 *
 * The entity resolves the bag through `resolveOptions` and `resolveOptionFields`: an `options`
 * value that is not a plain object, or a field that fails its check (`script`, `input`, `result`,
 * or a `grace` outside the safe-integer range `0..2_147_483_647`), is refused with a
 * `ContractError`.
 *
 * @typeParam TInput - The work payload each job carries (inferred from `input`)
 * @typeParam TResult - The value a thread resolves for a job (inferred from `result`)
 */
export interface NodeWorkerOptions<TInput, TResult> {
	readonly on?: EmitterHooks<QueueEventMap<TResult>>
	readonly error?: EmitterErrorHandler
	readonly script: string | URL
	readonly input: Guard<TInput>
	readonly result: Guard<TResult>
	readonly workerData?: unknown
	readonly concurrency?: number
	readonly retries?: number
	readonly timeout?: number
	readonly grace?: number
	readonly store?: QueueStoreInterface<TInput>
}

/**
 * Represents the composition entity behind {@link createNodeWorker}: a queue over pooled worker
 * threads built from one {@link NodeWorkerOptions} bag.
 *
 * @remarks
 * The behavioral contract of `NodeWorker`: construction captures and validates the options, and
 * `build` composes the core worker over pooled `Thread` instances. Each `build` call returns an
 * independent queue and pool, and the caller owns its `destroy`.
 *
 * @typeParam TInput - The work payload each job carries
 * @typeParam TResult - The value a thread resolves for a job
 *
 * @example
 * ```ts
 * import { NodeWorker } from '@orkestrel/worker/server'
 *
 * const entity = new NodeWorker({
 * 	script: new URL('./double.js', import.meta.url),
 * 	input: (value): value is number => typeof value === 'number',
 * 	result: (value): value is number => typeof value === 'number',
 * })
 * const queue = entity.build()
 * await queue.destroy()
 * ```
 */
export interface NodeWorkerInterface<TInput, TResult> {
	/**
	 * Builds the queue backed by pooled worker threads.
	 *
	 * @returns A `QueueInterface` dispatching jobs across pooled worker threads
	 * @throws Error Thrown when the underlying queue or pool refuses the captured options
	 */
	build(): QueueInterface<TInput, TResult>
}

/**
 * Configures `serveWorker` — the worker-side entry a thread script registers.
 *
 * @remarks
 * - `input` — narrows each inbound payload inside the thread; an invalid payload replies
 *   with an error envelope rather than running the handler. Supplies the `TInput`
 *   inference for the handler.
 * - `handler` — runs one job; receives the narrowed input and the Queue's context.
 *   `context.id` is the stable Queue idempotency key across retries and crash restore;
 *   it identifies work, not a caller, and is not authentication or authorization evidence.
 *   `context.signal` is per attempt and fires when the main side aborts that attempt
 *   (cooperative). The handler may be async; its resolved value (which must be
 *   structured-cloneable) is the reply.
 *
 * @typeParam TInput - The work payload (inferred from `input`)
 * @typeParam TResult - The value the handler resolves (the reply payload)
 */
export interface ServeWorkerOptions<TInput, TResult> {
	readonly input: Guard<TInput>
	readonly handler: (input: TInput, context: QueueContext) => Promise<TResult> | TResult
}
