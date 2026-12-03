import type { Guard } from '@orkestrel/contract'
import type { QueueContext } from '@orkestrel/queue'
import type { WebThread } from './types.js'
import { attempt, isError, isRecord } from '@orkestrel/contract'
import { BrowserThread } from './BrowserThread.js'
import { isWebReply } from './helpers.js'

/**
 * Represents one dispatched Web Worker job whose `promise` settles with the guarded reply.
 *
 * @remarks
 * Posts `{ id, job, command: 'run', input }` (with optional transferable buffers), checks the
 * latched `WebThread.death` state synchronously before attaching listeners, enforces `result`
 * narrowing without type assertions, and terminates + evicts the worker on abort or protocol
 * corruption.
 *
 * @typeParam TResult - The guarded reply type resolved by `promise`
 *
 * @example
 * ```ts
 * import { BrowserJob, createBrowserThread } from '@orkestrel/worker/browser'
 *
 * const isNumber = (value: unknown): value is number => typeof value === 'number'
 * const thread = await createBrowserThread(new URL('./double.js', import.meta.url))
 * const job = new BrowserJob(thread, 21, { id: 'j1', signal: new AbortController().signal }, isNumber)
 * await job.promise
 * thread.worker.terminate()
 * ```
 */
export class BrowserJob<TResult> {
	readonly #thread: WebThread
	readonly #worker: Worker
	readonly #input: unknown
	readonly #context: QueueContext
	readonly #result: Guard<TResult>
	readonly #transfer: readonly Transferable[]
	readonly #id = crypto.randomUUID()
	readonly #promise: Promise<TResult>
	readonly #fulfill: (value: TResult | PromiseLike<TResult>) => void
	readonly #reject: (reason?: unknown) => void
	readonly #messageHandler: (event: MessageEvent) => void
	readonly #messageErrorHandler: () => void
	readonly #errorHandler: (event: ErrorEvent) => void
	readonly #abortHandler: () => void
	#settled = false

	/**
	 * Dispatches a single correlated job onto a leased `WebThread`.
	 *
	 * @param thread - The live browser worker thread wrapper
	 * @param input - The structured-cloneable input payload
	 * @param context - The queue execution context carrying job `id` and attempt `signal`
	 * @param result - The runtime type guard narrowing the reply payload
	 * @param transfer - Optional transferable handles passed zero-copy in `postMessage`
	 */
	constructor(
		thread: WebThread,
		input: unknown,
		context: QueueContext,
		result: Guard<TResult>,
		transfer: readonly Transferable[] = [],
	) {
		this.#thread = thread
		this.#worker = thread.worker
		this.#input = input
		this.#context = context
		this.#result = result
		this.#transfer = transfer
		const settlement = Promise.withResolvers<TResult>()
		this.#promise = settlement.promise
		this.#fulfill = settlement.resolve
		this.#reject = settlement.reject
		this.#messageHandler = this.#message.bind(this)
		this.#messageErrorHandler = this.#messageError.bind(this)
		this.#errorHandler = this.#error.bind(this)
		this.#abortHandler = this.#abort.bind(this)
		this.#start()
	}

	/** Resolves with the narrowed reply or rejects with the failure or cancellation cause. */
	get promise(): Promise<TResult> {
		return this.#promise
	}

	#start(): void {
		if (this.#thread.death !== undefined || !this.#thread.alive) {
			this.#fail(this.#thread.death ?? new Error('web worker is dead'))
			return
		}
		this.#worker.addEventListener('message', this.#messageHandler)
		this.#worker.addEventListener('messageerror', this.#messageErrorHandler)
		this.#worker.addEventListener('error', this.#errorHandler)
		if (this.#context.signal.aborted) {
			this.#abort()
			return
		}
		this.#context.signal.addEventListener('abort', this.#abortHandler, { once: true })
		try {
			this.#worker.postMessage(
				{
					id: this.#id,
					job: this.#context.id,
					command: 'run',
					input: this.#input,
				},
				[...this.#transfer],
			)
		} catch (error: unknown) {
			this.#evict()
			this.#fail(isError(error) ? error : new Error(String(error)))
		}
	}

	#message(event: MessageEvent): void {
		const value: unknown = event.data
		if (!isRecord(value)) return
		if (value.id !== this.#id) return
		if (!isWebReply(value, this.#id)) {
			this.#evict()
			this.#fail(new Error('malformed reply envelope from web worker'))
			return
		}
		if (!value.ok) {
			this.#fail(new Error(value.error))
			return
		}
		const narrowed = attempt(() => this.#result(value.value))
		if (!narrowed.success) {
			this.#fail(narrowed.error)
			return
		}
		if (!narrowed.value) {
			this.#fail(new Error('reply did not satisfy result guard'))
			return
		}
		this.#cleanup()
		this.#settled = true
		const accepted: unknown = value.value
		if (this.#result(accepted)) {
			this.#fulfill(accepted)
		}
	}

	#messageError(): void {
		this.#evict()
		this.#fail(new Error('web worker reply deserialization failed'))
	}

	#error(event: ErrorEvent): void {
		this.#evict()
		const detail = event.message === '' ? 'web worker error' : event.message
		this.#fail(event.error instanceof Error ? event.error : new Error(detail))
	}

	#abort(): void {
		if (this.#settled) return
		this.#cleanup()
		this.#settled = true
		try {
			this.#worker.postMessage({ id: this.#id, command: 'abort' })
		} catch {
			// Best-effort cooperative notification before hard termination.
		}
		this.#evict()
		const reason: unknown = this.#context.signal.reason
		this.#reject(reason instanceof Error ? reason : new Error(String(reason)))
	}

	#evict(): void {
		if (this.#thread instanceof BrowserThread) {
			this.#thread.terminate()
			return
		}
		this.#worker.terminate()
	}

	#fail(reason: unknown): void {
		if (this.#settled) return
		this.#cleanup()
		this.#settled = true
		this.#reject(reason)
	}

	#cleanup(): void {
		this.#worker.removeEventListener('message', this.#messageHandler)
		this.#worker.removeEventListener('messageerror', this.#messageErrorHandler)
		this.#worker.removeEventListener('error', this.#errorHandler)
		this.#context.signal.removeEventListener('abort', this.#abortHandler)
	}
}
