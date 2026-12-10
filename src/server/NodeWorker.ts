import type { EmitterErrorHandler, EmitterHooks } from '@orkestrel/emitter'
import type { Guard } from '@orkestrel/contract'
import type {
	QueueContext,
	QueueEventMap,
	QueueInterface,
	QueueStoreInterface,
} from '@orkestrel/queue'
import type { NodeThread, NodeWorkerInterface, NodeWorkerOptions } from './types.js'
import { createWorker } from '@src/core'
import {
	attempt,
	defaultOption,
	instanceOf,
	isFunction,
	isNumber,
	isObject,
	isRecord,
	isString,
	optionalOption,
	orOf,
	pickDefined,
	requiredOption,
	resolveOptionFields,
} from '@orkestrel/contract'
import { isQueueTimeout } from '@orkestrel/queue'
import { Job } from './Job.js'
import { Thread } from './Thread.js'

/**
 * Represents the composition entity behind {@link createNodeWorker}.
 *
 * @remarks
 * Supplies bound Pool and Queue operations without nested function assignments. The resulting
 * public entity is the plain core {@link QueueInterface}.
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
 * console.log(await queue.enqueue(21)) // 42
 * await queue.destroy()
 * ```
 */
export class NodeWorker<TInput, TResult> implements NodeWorkerInterface<TInput, TResult> {
	readonly #on: EmitterHooks<QueueEventMap<TResult>> | undefined
	readonly #error: EmitterErrorHandler | undefined
	readonly #script: string | URL
	readonly #input: Guard<TInput>
	readonly #result: Guard<TResult>
	readonly #workerData: unknown
	readonly #concurrency: number | undefined
	readonly #retries: number | undefined
	readonly #timeout: number | undefined
	readonly #grace: number
	readonly #store: QueueStoreInterface<TInput> | undefined

	/**
	 * Captures worker pool configuration for building a queued worker-thread facade.
	 *
	 * @param options - Worker script, guards, and queue/pool knobs
	 * @throws {ContractError} Thrown when `options` is not a plain object, carries an undeclared
	 *   key, has a malformed `script`, `input`, or `result`, or has a `grace` outside the
	 *   safe-integer range `0..2_147_483_647`
	 */
	constructor(options: NodeWorkerOptions<TInput, TResult>) {
		// A runtime check cannot recover a generic type, so the `on`, `error`, `input`, `result`, and
		// `store` predicates prove the member's shape and carry the type `NodeWorkerOptions` declares.
		// Each key is read once, in declaration order; the queue and pool own their own validation.
		const resolved = resolveOptionFields(
			options,
			{
				on: optionalOption((value): value is EmitterHooks<QueueEventMap<TResult>> =>
					isRecord(value),
				),
				error: optionalOption((value): value is EmitterErrorHandler => isFunction(value)),
				script: requiredOption(orOf(isString, instanceOf(URL))),
				input: requiredOption((value): value is Guard<TInput> => isFunction(value)),
				result: requiredOption((value): value is Guard<TResult> => isFunction(value)),
				workerData: optionalOption((_value): _value is unknown => true),
				concurrency: optionalOption(isNumber),
				retries: optionalOption(isNumber),
				timeout: optionalOption(isNumber),
				grace: defaultOption(isQueueTimeout, 0, { limit: 'a safe integer in 0..2147483647' }),
				store: optionalOption((value): value is QueueStoreInterface<TInput> => isObject(value)),
			},
			{ door: 'NodeWorker' },
		)
		this.#on = resolved.on
		this.#error = resolved.error
		this.#script = resolved.script
		this.#input = resolved.input
		this.#result = resolved.result
		this.#workerData = resolved.workerData
		this.#concurrency = resolved.concurrency
		this.#retries = resolved.retries
		this.#timeout = resolved.timeout
		this.#grace = resolved.grace
		this.#store = resolved.store
	}

	/** Builds the underlying `QueueInterface` backed by pooled worker threads. */
	build(): QueueInterface<TInput, TResult> {
		return createWorker<TInput, NodeThread, TResult>({
			pool: {
				create: this.#create.bind(this),
				destroy: this.#destroy.bind(this),
				validate: this.#validate.bind(this),
				...(this.#concurrency !== undefined ? { max: this.#concurrency } : {}),
			},
			handler: this.#handle.bind(this),
			...(this.#on !== undefined ? { on: this.#on } : {}),
			...(this.#error !== undefined ? { error: this.#error } : {}),
			...(this.#concurrency !== undefined ? { concurrency: this.#concurrency } : {}),
			...(this.#retries !== undefined ? { retries: this.#retries } : {}),
			...(this.#timeout !== undefined ? { timeout: this.#timeout } : {}),
			...(this.#store !== undefined ? { store: this.#store } : {}),
		})
	}

	#create(): Promise<NodeThread> {
		return new Thread(this.#script, pickDefined({ workerData: this.#workerData })).ready
	}

	async #destroy(thread: NodeThread): Promise<void> {
		await thread.worker.terminate()
	}

	#validate(thread: NodeThread): boolean {
		return thread.alive && thread.worker.threadId > 0
	}

	#handle(input: TInput, thread: NodeThread, context: QueueContext): Promise<TResult> {
		const outcome = attempt(() => this.#input(input))
		if (!outcome.success) return Promise.reject(outcome.error)
		if (!outcome.value) {
			return Promise.reject(new Error('input did not satisfy input guard'))
		}
		return new Job(thread, { input, context, result: this.#result, grace: this.#grace }).promise
	}
}
