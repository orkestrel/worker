import type { ThreadInterface, ThreadOptions } from './types.js'
import { Worker as ThreadWorker } from 'node:worker_threads'
import { optionalOption, pickDefined, resolveOptionFields } from '@orkestrel/contract'

/**
 * Represents one live `node:worker_threads` thread plus its latched liveness state.
 *
 * @remarks
 * Liveness and the first terminal error live behind runtime-private fields. Thread `error`,
 * `messageerror`, and `exit` all latch death, so pool validation cannot reuse a thread whose
 * inbound message could not be deserialized. `ready` resolves when the thread comes online and
 * rejects when it errors or exits first.
 *
 * @example
 * ```ts
 * import { Thread } from '@orkestrel/worker/server'
 *
 * const thread = new Thread(new URL('./double.js', import.meta.url), { workerData: { scale: 2 } })
 * const ready = await thread.ready
 * console.log(ready.alive) // true
 * thread.evict()
 * console.log(thread.alive) // false
 * await thread.worker.terminate()
 * ```
 */
export class Thread implements ThreadInterface {
	readonly #worker: ThreadWorker
	readonly #promise: Promise<ThreadInterface>
	readonly #resolve: (value: ThreadInterface | PromiseLike<ThreadInterface>) => void
	readonly #reject: (reason?: unknown) => void
	readonly #recordHandler: (error: Error) => void
	readonly #recordExitHandler: (code: number) => void
	readonly #onlineHandler: () => void
	readonly #spawnErrorHandler: (error: Error) => void
	readonly #spawnExitHandler: (code: number) => void
	#alive = true
	#death: Error | undefined

	/**
	 * Spawns a worker thread that runs `script`.
	 *
	 * @param script - The worker module the thread runs (its module must call `serveWorker`)
	 * @param options - Optional `workerData` cloned to the thread at spawn
	 * @throws {ContractError} Thrown when `options` is not a plain object or carries an undeclared key
	 */
	constructor(script: string | URL, options?: ThreadOptions) {
		const resolved = resolveOptionFields(
			options,
			{ workerData: optionalOption((_value): _value is unknown => true) },
			{ door: 'Thread' },
		)
		this.#worker = new ThreadWorker(script, pickDefined({ workerData: resolved.workerData }))
		const readiness = Promise.withResolvers<ThreadInterface>()
		this.#promise = readiness.promise
		this.#resolve = readiness.resolve
		this.#reject = readiness.reject
		this.#recordHandler = this.#record.bind(this)
		this.#recordExitHandler = this.#recordExit.bind(this)
		this.#onlineHandler = this.#online.bind(this)
		this.#spawnErrorHandler = this.#spawnError.bind(this)
		this.#spawnExitHandler = this.#spawnExit.bind(this)

		this.#worker.on('error', this.#recordHandler)
		this.#worker.on('messageerror', this.#recordHandler)
		this.#worker.on('exit', this.#recordExitHandler)
		this.#worker.once('online', this.#onlineHandler)
		this.#worker.once('error', this.#spawnErrorHandler)
		this.#worker.once('exit', this.#spawnExitHandler)
	}

	get worker(): ThreadWorker {
		return this.#worker
	}

	get alive(): boolean {
		return this.#alive
	}

	get death(): Error | undefined {
		return this.#death
	}

	get ready(): Promise<ThreadInterface> {
		return this.#promise
	}

	evict(): void {
		this.#alive = false
	}

	#record(error: Error): void {
		this.#alive = false
		if (this.#death === undefined) this.#death = error
	}

	#recordExit(code: number): void {
		this.#alive = false
		if (this.#death === undefined) {
			this.#death = new Error(`worker thread exited (code ${String(code)})`)
		}
	}

	#online(): void {
		this.#worker.off('error', this.#spawnErrorHandler)
		this.#worker.off('exit', this.#spawnExitHandler)
		this.#resolve(this)
	}

	#spawnError(error: Error): void {
		this.#worker.off('online', this.#onlineHandler)
		this.#worker.off('exit', this.#spawnExitHandler)
		this.#reject(error)
	}

	#spawnExit(code: number): void {
		this.#worker.off('online', this.#onlineHandler)
		this.#worker.off('error', this.#spawnErrorHandler)
		this.#reject(new Error(`worker thread exited before coming online (code ${String(code)})`))
	}
}
