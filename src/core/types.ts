import type { EmitterErrorHandler, EmitterHooks } from '@orkestrel/emitter'
import type { PoolOptions } from '@orkestrel/pool'
import type { QueueContext, QueueEventMap, QueueStoreInterface } from '@orkestrel/queue'

/**
 * Represents one dispatched worker job whose `promise` settles with the narrowed reply.
 *
 * @remarks
 * The behavioral contract shared by `Job` (server) and `BrowserJob` (browser): construction
 * dispatches the job onto a leased thread at once, and `promise` settles exactly once with the
 * narrowed reply or with the failure, abort, thread death, or protocol-corruption cause.
 *
 * @typeParam TResult - The narrowed reply type resolved by `promise`
 *
 * @example
 * ```ts
 * import type { JobInterface } from '@orkestrel/worker'
 *
 * async function settle(job: JobInterface<number>): Promise<number> {
 * 	return await job.promise
 * }
 * ```
 */
export interface JobInterface<TResult> {
	/** Resolves with the narrowed reply or rejects with the failure or abort. */
	readonly promise: Promise<TResult>
}

/**
 * Represents the context one worker job carries onto a thread: the stable queue job id and the
 * running attempt's abort signal.
 *
 * @remarks
 * `Job` and `BrowserJob` take it as their `context` option, and the `serveWorker` and
 * `serveWebWorker` handlers receive it. A queue's `QueueContext` is assignable to it, so a queue
 * handler passes its own context through. The wire carries no attempt number, so neither does
 * this context.
 *
 * @example
 * ```ts
 * import type { JobContext } from '@orkestrel/worker'
 *
 * const context: JobContext = { id: 'job-1', signal: new AbortController().signal }
 * ```
 */
export interface JobContext {
	/** Holds the stable queue job id, equal across retries and restore; it identifies work, not a caller. */
	readonly id: string
	/** Fires when the running attempt is aborted, its timeout included. */
	readonly signal: AbortSignal
}

/**
 * Represents a worker-to-main reply envelope in the worker wire protocol.
 *
 * @remarks
 * A discriminated union on `ok`: `true` carries an opaque `value` narrowed at the boundary by
 * the `result` guard with no assertion; `false` carries a string `error`. The `id` ties a reply
 * to its job, so a foreign-id message is ignored. The same envelope serves Node worker threads
 * and browser Web Workers.
 *
 * @example
 * ```ts
 * import type { Reply } from '@orkestrel/worker'
 *
 * const reply: Reply = { id: 'job-1', ok: true, value: 42 }
 * ```
 */
export type Reply =
	| { readonly id: string; readonly ok: true; readonly value: unknown }
	| { readonly id: string; readonly ok: false; readonly error: string }

/** Runs one worker job with a leased pool resource. */
export type WorkerHandler<TInput, TResource, TResult> = (
	input: TInput,
	resource: TResource,
	context: QueueContext,
) => Promise<TResult> | TResult

/**
 * Configures `createWorker`.
 *
 * @remarks
 * - `handler` — runs each job against an acquired pool resource; rejecting triggers a
 *   retry while attempts remain (delegated to the underlying queue).
 * - `pool` — the resource options from {@link PoolOptions}, refusing values that can carry
 *   `capacity`, forwarded to the owned pool for validation. When both
 *   `max` and `min` are absent, `max` defaults to `concurrency`. With `min`, the pool defaults
 *   `max` to `min`, requires equality and `restarts`, and starts warming at construction.
 *   The floor can exceed queue concurrency; `watch` observes each resource's loss.
 * - `concurrency` — the maximum jobs in flight at once; it must be a positive safe
 *   integer, as validated by the underlying queue. Default: 1.
 * - `retries` — the default extra attempts per job on failure. Default: 0.
 * - `timeout` — the default per-attempt deadline in milliseconds. Default: no per-attempt
 *   deadline.
 * - `store` — durable backing; outstanding entries survive a restart; call
 *   `restore()` to re-run them.
 * - `on` — the reserved {@link EmitterHooks} key: initial listeners for the worker's
 *   {@link QueueEventMap} (the job lifecycle it surfaces from its underlying queue), wired
 *   at construction.
 */
export interface WorkerOptions<TInput, TResource, TResult> {
	readonly on?: EmitterHooks<QueueEventMap<TResult>>
	/** Holds the emitter's listener-error handler; a listener throw routes here, not to a domain event. */
	readonly error?: EmitterErrorHandler
	readonly handler: WorkerHandler<TInput, TResource, TResult>
	readonly pool: Omit<PoolOptions<TResource>, 'capacity'> & { readonly capacity?: never }
	readonly concurrency?: number
	readonly retries?: number
	/** Holds integer milliseconds in `0..2_147_483_647`; `0` disables the per-attempt deadline. */
	readonly timeout?: number
	readonly store?: QueueStoreInterface<TInput>
}
