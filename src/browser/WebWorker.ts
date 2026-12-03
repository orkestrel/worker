import type { Guard } from '@orkestrel/contract'
import type { EmitterErrorHandler, EmitterHooks } from '@orkestrel/emitter'
import type {
	QueueContext,
	QueueEventMap,
	QueueInterface,
	QueueStoreInterface,
} from '@orkestrel/queue'
import type { WebThread, WebWorkerOptions, WebWorkerScript } from './types.js'
import { createWorker } from '@src/core'
import { attempt, isSafeInteger } from '@orkestrel/contract'
import { BrowserJob } from './BrowserJob.js'
import { BrowserThread } from './BrowserThread.js'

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
export class WebWorker<TInput, TResult> {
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
	 * @throws Error Thrown when `options.grace` is defined and is not a safe integer in
	 *   `0..2_147_483_647`
	 */
	constructor(options: WebWorkerOptions<TInput, TResult>) {
		this.#on = options.on
		this.#error = options.error
		this.#script = options.script
		this.#name = options.name
		this.#input = options.input
		this.#result = options.result
		this.#transfer = options.transfer
		this.#concurrency = options.concurrency
		this.#retries = options.retries
		this.#timeout = options.timeout
		const grace = options.grace
		if (grace !== undefined && (!isSafeInteger(grace) || grace < 0 || grace > 2_147_483_647)) {
			throw new Error('grace must be a safe integer in 0..2147483647 milliseconds')
		}
		this.#grace = grace ?? 0
		this.#store = options.store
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
			thread.terminate()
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
		return new BrowserJob(thread, input, context, this.#result, transfers, this.#grace).promise
	}
}
