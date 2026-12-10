import type { Guard } from '@orkestrel/contract'
import type { EmitterErrorHandler, EmitterHooks } from '@orkestrel/emitter'
import type {
	QueueContext,
	QueueEventMap,
	QueueInterface,
	QueueStoreInterface,
} from '@orkestrel/queue'
import type { WebThread, WebWorkerInterface, WebWorkerOptions, WebWorkerScript } from './types.js'
import { createWorker } from '@src/core'
import {
	attempt,
	defaultOption,
	isFunction,
	isNumber,
	isObject,
	isRecord,
	isString,
	optionalOption,
	requiredOption,
	resolveOptionFields,
} from '@orkestrel/contract'
import { BrowserJob } from './BrowserJob.js'
import { BrowserThread } from './BrowserThread.js'
import { isQueueTimeout } from '@orkestrel/queue'

/**
 * Represents the composition entity backing {@link createWebWorker} over browser Web Workers.
 *
 * @remarks
 * Composes core `createWorker` (`Queue` × `Pool`) with dedicated module `Worker` instances,
 * zero-`as` input/result guards, and optional zero-copy `Transferable` handoff on dispatch.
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
export class WebWorker<TInput, TResult> implements WebWorkerInterface<TInput, TResult> {
	readonly #on: EmitterHooks<QueueEventMap<TResult>> | undefined
	readonly #error: EmitterErrorHandler | undefined
	readonly #script: WebWorkerScript
	readonly #name: string | undefined
	readonly #input: Guard<TInput>
	readonly #result: Guard<TResult>
	readonly #transfer: ((input: TInput) => readonly Transferable[]) | undefined
	readonly #concurrency: number | undefined
	readonly #retries: number | undefined
	readonly #timeout: number | undefined
	readonly #grace: number
	readonly #store: QueueStoreInterface<TInput> | undefined

	/**
	 * Captures worker pool configuration for building a queued browser Web Worker facade.
	 *
	 * @param options - Worker script, guards, optional transfer selector, and queue/pool knobs
	 * @throws {ContractError} Thrown when `options` is not a plain object, carries an undeclared
	 *   key, has a malformed `script`, `input`, `result`, or `transfer`, or has a `grace` outside
	 *   the safe-integer range `0..2_147_483_647`
	 */
	constructor(options: WebWorkerOptions<TInput, TResult>) {
		// A runtime check cannot recover a generic type, so the `on`, `error`, `input`, `result`,
		// `transfer`, and `store` predicates prove the member's shape and carry the type
		// `WebWorkerOptions` declares. Each key is read once; the queue and pool own their own
		// validation.
		const resolved = resolveOptionFields(
			options,
			{
				on: optionalOption((value): value is EmitterHooks<QueueEventMap<TResult>> =>
					isRecord(value),
				),
				error: optionalOption((value): value is EmitterErrorHandler => isFunction(value)),
				script: requiredOption(
					(value): value is WebWorkerScript =>
						isString(value) || value instanceof URL || isFunction(value),
				),
				name: optionalOption(isString),
				input: requiredOption((value): value is Guard<TInput> => isFunction(value)),
				result: requiredOption((value): value is Guard<TResult> => isFunction(value)),
				transfer: optionalOption((value): value is (input: TInput) => readonly Transferable[] =>
					isFunction(value),
				),
				concurrency: optionalOption(isNumber),
				retries: optionalOption(isNumber),
				timeout: optionalOption(isNumber),
				grace: defaultOption(isQueueTimeout, 0, { limit: 'a safe integer in 0..2147483647' }),
				store: optionalOption((value): value is QueueStoreInterface<TInput> => isObject(value)),
			},
			{ door: 'WebWorker' },
		)
		this.#on = resolved.on
		this.#error = resolved.error
		this.#script = resolved.script
		this.#name = resolved.name
		this.#input = resolved.input
		this.#result = resolved.result
		this.#transfer = resolved.transfer
		this.#concurrency = resolved.concurrency
		this.#retries = resolved.retries
		this.#timeout = resolved.timeout
		this.#grace = resolved.grace
		this.#store = resolved.store
	}

	/** Builds the underlying `QueueInterface` backed by pooled module Web Workers. */
	build(): QueueInterface<TInput, TResult> {
		return createWorker<TInput, WebThread, TResult>({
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

	#create(): Promise<WebThread> {
		return new BrowserThread(
			this.#script,
			this.#name !== undefined ? { name: this.#name } : undefined,
		).ready
	}

	#destroy(thread: WebThread): Promise<void> {
		if (thread instanceof BrowserThread) {
			thread.destroy()
		} else {
			thread.worker.terminate()
		}
		return Promise.resolve()
	}

	#validate(thread: WebThread): boolean {
		return thread.alive && thread.death === undefined
	}

	#handle(input: TInput, thread: WebThread, context: QueueContext): Promise<TResult> {
		const outcome = attempt(() => this.#input(input))
		if (!outcome.success) return Promise.reject(outcome.error)
		if (!outcome.value) {
			return Promise.reject(new Error('input did not satisfy input guard'))
		}
		const transfers = this.#transfer === undefined ? [] : this.#transfer(input)
		return new BrowserJob(thread, {
			input,
			context,
			result: this.#result,
			transfer: transfers,
			grace: this.#grace,
		}).promise
	}
}
