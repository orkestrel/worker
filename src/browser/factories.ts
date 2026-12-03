import type { QueueInterface } from '@orkestrel/queue'
import type { BrowserThreadOptions, WebThread, WebWorkerOptions, WebWorkerScript } from './types.js'
import { BrowserThread } from './BrowserThread.js'
import { WebWorker } from './WebWorker.js'

/**
 * Starts one browser module Web Worker and resolves it as a {@link WebThread}.
 *
 * @remarks
 * Wraps {@link BrowserThread} for standalone callers driving one worker outside a queue pool.
 *
 * @param script - The module worker URL, path, or factory returning a `Worker`
 * @param options - Optional worker `name`
 * @returns A promise resolving the live {@link WebThread} handle
 *
 * @example
 * ```ts
 * import { createBrowserThread } from '@orkestrel/worker/browser'
 *
 * const thread = await createBrowserThread(new URL('./worker.js', import.meta.url))
 * thread.worker.terminate()
 * ```
 */
export function createBrowserThread(
	script: WebWorkerScript,
	options?: BrowserThreadOptions,
): Promise<WebThread> {
	return new BrowserThread(script, options).ready
}

/**
 * Creates a queued, pooled worker backed by browser module Web Workers.
 *
 * @remarks
 * Composes core `createWorker` (`Queue` × `Pool`) with pooled Web Workers and optional zero-copy
 * `Transferable` dispatch/reply support, returning the shared `QueueInterface`.
 *
 * @typeParam TInput - The input payload type inferred from `options.input`
 * @typeParam TResult - The reply type inferred from `options.result`
 * @param options - Worker script, input/result guards, optional transfer hook, and queue knobs
 * @returns A `QueueInterface` dispatching jobs across pooled browser Web Workers
 *
 * @example
 * ```ts
 * import { createWebWorker } from '@orkestrel/worker/browser'
 *
 * const worker = createWebWorker({
 * 	script: new URL('./double.js', import.meta.url),
 * 	input: (value): value is number => typeof value === 'number',
 * 	result: (value): value is number => typeof value === 'number',
 * 	concurrency: 2,
 * })
 * await worker.destroy()
 * ```
 */
export function createWebWorker<TInput, TResult>(
	options: WebWorkerOptions<TInput, TResult>,
): QueueInterface<TInput, TResult> {
	return new WebWorker(options).build()
}
