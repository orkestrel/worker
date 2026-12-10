import type { BrowserThreadInterface, BrowserThreadOptions, WebWorkerScript } from './types.js'
import { isString, optionalOption, pickDefined, resolveOptionFields } from '@orkestrel/contract'

/**
 * Represents a live browser module Web Worker and its latched terminal liveness state.
 *
 * @remarks
 * Attaches persistent `error` and `messageerror` listeners to flip `alive` to `false` and
 * record `death` so later dispatches fail synchronously instead of dangling.
 *
 * @example
 * ```ts
 * import { BrowserThread } from '@orkestrel/worker/browser'
 *
 * const thread = new BrowserThread(new URL('./worker.js', import.meta.url))
 * await thread.ready
 * thread.destroy()
 * ```
 */
export class BrowserThread implements BrowserThreadInterface {
	readonly #worker: Worker
	readonly #ready: Promise<BrowserThreadInterface>
	readonly #recordErrorHandler: (event: ErrorEvent) => void
	readonly #recordMessageErrorHandler: () => void
	#alive = true
	#death: Error | undefined

	/**
	 * Spawns a dedicated module Web Worker for `script`.
	 *
	 * @param script - The worker module URL, path, or factory returning a `Worker`
	 * @param options - Optional worker `name` passed to the `Worker` constructor when `script` is a URL or path
	 * @throws {ContractError} Thrown when `options` is not a plain object, carries an undeclared
	 *   key, or has a non-string `name`
	 */
	constructor(script: WebWorkerScript, options?: BrowserThreadOptions) {
		const resolved = resolveOptionFields(
			options,
			{ name: optionalOption(isString) },
			{ door: 'BrowserThread' },
		)
		if (typeof script === 'function') {
			this.#worker = script()
		} else {
			if (typeof globalThis.Worker !== 'function') {
				throw new Error('Web Worker constructor is unavailable in this environment')
			}
			this.#worker = new globalThis.Worker(script, {
				type: 'module',
				...pickDefined({ name: resolved.name }),
			})
		}
		this.#recordErrorHandler = this.#recordError.bind(this)
		this.#recordMessageErrorHandler = this.#recordMessageError.bind(this)
		this.#worker.addEventListener('error', this.#recordErrorHandler)
		this.#worker.addEventListener('messageerror', this.#recordMessageErrorHandler)
		this.#ready = Promise.resolve(this)
	}

	/** Holds the underlying browser `Worker` instance. */
	get worker(): Worker {
		return this.#worker
	}

	/** Reports whether the worker remains eligible for dispatch. */
	get alive(): boolean {
		return this.#alive
	}

	/** Holds the first latched terminal worker error when dead, or `undefined` while alive. */
	get death(): Error | undefined {
		return this.#death
	}

	/** Resolves once the worker handle has attached its terminal listeners. */
	get ready(): Promise<BrowserThreadInterface> {
		return this.#ready
	}

	/** Marks the thread dead so the owning pool replaces it on the next lease. */
	evict(): void {
		this.#alive = false
	}

	/** Marks the thread dead and immediately terminates the underlying Web Worker. */
	destroy(): void {
		this.#alive = false
		if (this.#death === undefined) this.#death = new Error('web worker terminated')
		this.#worker.terminate()
	}

	#recordError(event: ErrorEvent): void {
		this.#alive = false
		if (this.#death !== undefined) return
		const detail = event.message === '' ? 'web worker error' : event.message
		this.#death = event.error instanceof Error ? event.error : new Error(detail)
	}

	#recordMessageError(): void {
		this.#alive = false
		if (this.#death === undefined) this.#death = new Error('web worker messageerror')
	}
}
