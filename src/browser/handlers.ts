import type { ServeWebWorkerOptions } from './types.js'
import { attempt } from '@orkestrel/contract'
import { isWebWorkerPort } from './helpers.js'

/**
 * Registers the browser worker-side run and abort protocol on a module Web Worker scope or port.
 *
 * @remarks
 * Reads `options.port` or falls back to `globalThis` when running inside a Dedicated Worker scope
 * (a safe no-op on Window main threads or Node where `'document'` or worker messaging differs).
 * Validates every inbound envelope with non-throwing guards, executes `handler(value, context)`,
 * and transfers result buffers when `options.transfer` returns handles.
 *
 * @typeParam TInput - The input type narrowed by `options.input`
 * @typeParam TResult - The resolved output type passed back in `{ id, ok: true, value }`
 * @param options - Guard, handler, optional reply transfer selector, and optional test port
 *
 * @example
 * ```ts
 * import { serveWebWorker } from '@orkestrel/worker/browser'
 *
 * serveWebWorker<number, number>({
 * 	input: (value): value is number => typeof value === 'number',
 * 	handler: (value) => value * 2,
 * })
 * ```
 */
export function serveWebWorker<TInput, TResult>(
	options: ServeWebWorkerOptions<TInput, TResult>,
): void {
	const candidate: unknown = options.port ?? globalThis
	if (!isWebWorkerPort(candidate)) return
	const port = candidate
	const input = options.input
	const handler = options.handler
	const transfer = options.transfer

	port.addEventListener('message', (event: MessageEvent) => {
		const envelope = attempt(() => {
			const raw: unknown = event.data
			if (typeof raw === 'object' && raw !== null && !Array.isArray(raw)) {
				const command = 'command' in raw ? raw.command : undefined
				const correlation = 'id' in raw ? raw.id : undefined
				const job = 'job' in raw ? raw.job : undefined
				const carried = 'input' in raw
				const payload = carried ? raw.input : undefined
				return { command, correlation, job, carried, payload }
			}
			return undefined
		})
		if (!envelope.success || envelope.value === undefined) return
		const { command, correlation, job, carried, payload } = envelope.value
		if (typeof correlation !== 'string') return
		const id = correlation
		if (command === 'abort') return
		if (command !== 'run' || typeof job !== 'string' || !carried) return
		const entry = job
		const controller = new AbortController()
		const controllers = new AbortController()

		if (typeof EventTarget === 'function' && port instanceof EventTarget) {
			port.addEventListener(
				'message',
				(abortEvent) => {
					if (!(abortEvent instanceof MessageEvent)) return
					const note = attempt(() => {
						const raw: unknown = abortEvent.data
						if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) return undefined
						return {
							command: 'command' in raw ? raw.command : undefined,
							correlation: 'id' in raw ? raw.id : undefined,
						}
					})
					if (note.success && note.value?.command === 'abort' && note.value.correlation === id) {
						controller.abort()
					}
				},
				{ signal: controllers.signal },
			)
		} else {
			port.addEventListener('message', (abortEvent) => {
				if (controllers.signal.aborted) return
				const note = attempt(() => {
					const raw: unknown = abortEvent.data
					if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) return undefined
					return {
						command: 'command' in raw ? raw.command : undefined,
						correlation: 'id' in raw ? raw.id : undefined,
					}
				})
				if (note.success && note.value?.command === 'abort' && note.value.correlation === id) {
					controller.abort()
				}
			})
		}

		void Promise.resolve()
			.then(() => {
				if (!input(payload)) {
					throw new Error('input did not satisfy input guard')
				}
				return handler(payload, { id: entry, signal: controller.signal })
			})
			.then((result) => {
				controllers.abort()
				const list = transfer === undefined ? [] : [...transfer(result)]
				port.postMessage({ id, ok: true, value: result }, list)
			})
			.catch((error: unknown) => {
				controllers.abort()
				const description = attempt(() => (error instanceof Error ? error.message : String(error)))
				const message = description.success ? description.value : 'web worker operation failed'
				try {
					port.postMessage({ id, ok: false, error: message })
				} catch {
					// Ignore secondary transfer failures cleanly.
				}
			})
	})
}
