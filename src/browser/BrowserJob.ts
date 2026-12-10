import type { Guard } from '@orkestrel/contract'
import type { QueueContext } from '@orkestrel/queue'
import type { BrowserJobInterface, BrowserJobOptions, WebThread } from './types.js'
import {
	arrayOf,
	defaultOption,
	isError,
	isFunction,
	isObject,
	isRecord,
	optionalOption,
	requiredOption,
	resolveOptionFields,
} from '@orkestrel/contract'
import { isQueueTimeout } from '@orkestrel/queue'
import { isJobContext } from '@src/core'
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
 * The job moves through `running`, `draining`, and `settled`. With `grace` at `0`, an abort posts
 * `{ id, command: 'abort' }`, terminates the worker, and rejects at once. With a positive `grace`,
 * an abort posts the same envelope and enters `draining`: a matching reply within `grace`
 * milliseconds rejects the job and leaves the worker alive for the next job, while a worker
 * `error`, a `messageerror`, a malformed reply, or the expired `grace` timer terminates the worker
 * first. Every abort rejects with the exact `signal.reason`. A signal that is already aborted at
 * dispatch with a positive `grace` rejects without posting work or terminating the worker.
 *
 * @typeParam TResult - The guarded reply type resolved by `promise`
 *
 * @example
 * ```ts
 * import { BrowserJob, createBrowserThread } from '@orkestrel/worker/browser'
 *
 * const isNumber = (value: unknown): value is number => typeof value === 'number'
 * const thread = await createBrowserThread(new URL('./double.js', import.meta.url))
 * const job = new BrowserJob(thread, {
 * 	input: 21,
 * 	context: { id: 'j1', signal: new AbortController().signal },
 * 	result: isNumber,
 * })
 * await job.promise
 * thread.worker.terminate()
 * ```
 */
export class BrowserJob<TResult> implements BrowserJobInterface<TResult> {
	readonly #thread: WebThread
	readonly #worker: Worker
	readonly #input: unknown
	readonly #context: QueueContext
	readonly #result: Guard<TResult>
	readonly #transfer: readonly Transferable[]
	readonly #grace: number
	readonly #id = crypto.randomUUID()
	readonly #promise: Promise<TResult>
	readonly #fulfill: (value: TResult | PromiseLike<TResult>) => void
	readonly #reject: (reason?: unknown) => void
	readonly #messageHandler: (event: MessageEvent) => void
	readonly #messageErrorHandler: () => void
	readonly #errorHandler: (event: ErrorEvent) => void
	readonly #abortHandler: () => void
	readonly #expireHandler: () => void
	#state: 'running' | 'draining' | 'settled' = 'running'
	#timer: ReturnType<typeof setTimeout> | undefined

	/**
	 * Dispatches a single correlated job onto a leased `WebThread`.
	 *
	 * @param thread - The live browser worker thread wrapper
	 * @param options - The `input` payload, queue `context`, `result` guard, and optional
	 *   `transfer` handles and `grace`
	 * @throws {ContractError} Thrown when `options` is not a plain object, `context`, `result`, or
	 *   `transfer` is malformed, or `grace` is not a safe integer in `0..2_147_483_647`
	 */
	constructor(thread: WebThread, options: BrowserJobOptions<TResult>) {
		const resolved = resolveOptionFields(
			options,
			{
				input: optionalOption((_value): _value is unknown => true),
				context: requiredOption(isJobContext),
				// A runtime check cannot recover the generic guard type; the predicate carries the type
				// `BrowserJobOptions` declares.
				result: requiredOption((value): value is Guard<TResult> => isFunction(value)),
				transfer: defaultOption(
					(value): value is readonly Transferable[] => arrayOf(isObject)(value),
					[],
				),
				grace: defaultOption(isQueueTimeout, 0, { limit: 'a safe integer in 0..2147483647' }),
			},
			{ door: 'BrowserJob' },
		)
		this.#thread = thread
		this.#worker = thread.worker
		this.#input = resolved.input
		this.#context = resolved.context
		this.#result = resolved.result
		this.#transfer = resolved.transfer
		this.#grace = resolved.grace
		const settlement = Promise.withResolvers<TResult>()
		this.#promise = settlement.promise
		this.#fulfill = settlement.resolve
		this.#reject = settlement.reject
		this.#messageHandler = this.#message.bind(this)
		this.#messageErrorHandler = this.#messageError.bind(this)
		this.#errorHandler = this.#error.bind(this)
		this.#abortHandler = this.#abort.bind(this)
		this.#expireHandler = this.#expire.bind(this)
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
			if (this.#grace > 0) this.#fail(this.#context.signal.reason)
			else this.#abort()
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
			this.#fail(this.#cause(new Error('malformed reply envelope from web worker')))
			return
		}
		if (this.#state === 'draining') {
			this.#fail(this.#context.signal.reason)
			return
		}
		if (!value.ok) {
			this.#fail(new Error(value.error))
			return
		}
		const reply: unknown = value.value
		try {
			if (this.#result(reply)) this.#succeed(reply)
			else this.#fail(new Error('reply did not satisfy result guard'))
		} catch (error: unknown) {
			this.#fail(error)
		}
	}

	#messageError(): void {
		this.#evict()
		this.#fail(this.#cause(new Error('web worker reply deserialization failed')))
	}

	#error(event: ErrorEvent): void {
		this.#evict()
		const detail = event.message === '' ? 'web worker error' : event.message
		this.#fail(this.#cause(event.error instanceof Error ? event.error : new Error(detail)))
	}

	#abort(): void {
		if (this.#state !== 'running') return
		if (this.#grace > 0) {
			this.#drain()
			return
		}
		this.#cleanup()
		this.#state = 'settled'
		try {
			this.#worker.postMessage({ id: this.#id, command: 'abort' })
		} catch {
			// Best-effort cooperative notification before hard termination.
		}
		this.#evict()
		this.#reject(this.#context.signal.reason)
	}

	// Posts the cooperative abort and waits up to `grace` for the worker's matching reply.
	#drain(): void {
		this.#context.signal.removeEventListener('abort', this.#abortHandler)
		try {
			this.#worker.postMessage({ id: this.#id, command: 'abort' })
		} catch {
			this.#evict()
			this.#fail(this.#context.signal.reason)
			return
		}
		this.#state = 'draining'
		this.#timer = setTimeout(this.#expireHandler, this.#grace)
	}

	#expire(): void {
		if (this.#state !== 'draining') return
		this.#evict()
		this.#fail(this.#context.signal.reason)
	}

	// While draining, every terminal path reports the abort reason rather than its own cause.
	#cause(error: unknown): unknown {
		return this.#state === 'draining' ? this.#context.signal.reason : error
	}

	#evict(): void {
		if (this.#thread instanceof BrowserThread) {
			this.#thread.destroy()
			return
		}
		this.#worker.terminate()
	}

	#succeed(value: TResult): void {
		if (this.#state !== 'running') return
		this.#state = 'settled'
		this.#cleanup()
		this.#fulfill(value)
	}

	#fail(reason: unknown): void {
		if (this.#state === 'settled') return
		this.#cleanup()
		this.#state = 'settled'
		this.#reject(reason)
	}

	#cleanup(): void {
		clearTimeout(this.#timer)
		this.#worker.removeEventListener('message', this.#messageHandler)
		this.#worker.removeEventListener('messageerror', this.#messageErrorHandler)
		this.#worker.removeEventListener('error', this.#errorHandler)
		this.#context.signal.removeEventListener('abort', this.#abortHandler)
	}
}
