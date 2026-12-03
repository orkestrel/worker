import { describe, expect, it } from 'vitest'
import { isNumber } from '@orkestrel/contract'
import { waitForCondition } from '@orkestrel/test'
import { serveWebWorker } from '@src/browser'

describe('serveWebWorker', () => {
	it('executes run envelopes over a MessageChannel port and ignores main-thread globals', async () => {
		serveWebWorker<number, number>({ input: isNumber, handler: (n) => n * 3 })

		const channel = new MessageChannel()
		channel.port1.start()
		channel.port2.start()

		serveWebWorker<number, number>({
			input: isNumber,
			handler: (n) => n + 10,
			port: channel.port2,
		})

		const reply = await new Promise<unknown>((resolve) => {
			channel.port1.addEventListener('message', (event) => resolve(event.data), { once: true })
			channel.port1.postMessage({ id: 'r1', job: 'j1', command: 'run', input: 32 })
		})
		expect(reply).toEqual({ id: 'r1', ok: true, value: 42 })

		const guardFailure = await new Promise<unknown>((resolve) => {
			channel.port1.addEventListener('message', (event) => resolve(event.data), { once: true })
			channel.port1.postMessage({ id: 'r2', job: 'j2', command: 'run', input: 'not-a-number' })
		})
		expect(guardFailure).toEqual({
			id: 'r2',
			ok: false,
			error: 'input did not satisfy input guard',
		})
	})

	it('auto-starts a MessageChannel port without caller start', async () => {
		const channel = new MessageChannel()
		channel.port1.start()

		serveWebWorker<number, number>({
			input: isNumber,
			handler: (n) => n * 2,
			port: channel.port2,
		})

		const reply = await new Promise<unknown>((resolve) => {
			channel.port1.addEventListener('message', (event) => resolve(event.data), { once: true })
			channel.port1.postMessage({ id: 'auto-1', job: 'j-auto-1', command: 'run', input: 21 })
		})
		expect(reply).toEqual({ id: 'auto-1', ok: true, value: 42 })
	})

	it('registers one listener and cleans up abort state across sequential jobs', async () => {
		const listeners: Array<(event: MessageEvent) => void> = []
		const posted: unknown[] = []
		const starts: number[] = []
		const startedIds: string[] = []
		const abortedIds: string[] = []

		serveWebWorker<number, number>({
			input: isNumber,
			handler: (ms, { id, signal }) =>
				new Promise<number>((resolve, reject) => {
					startedIds.push(id)
					if (signal.aborted) {
						abortedIds.push(id)
						reject(new Error('aborted'))
						return
					}
					signal.addEventListener(
						'abort',
						() => {
							abortedIds.push(id)
							reject(new Error('aborted'))
						},
						{ once: true },
					)
					setTimeout(() => resolve(ms), ms)
				}),
			port: {
				start: () => {
					starts.push(1)
				},
				addEventListener: (_type, listener) => {
					listeners.push(listener)
				},
				postMessage: (message) => {
					posted.push(message)
				},
			},
		})

		expect(starts).toEqual([1])
		expect(listeners.length).toBe(1)

		listeners[0]?.(
			new MessageEvent('message', {
				data: { id: 'r1', job: 'j1', command: 'run', input: 5_000 },
			}),
		)
		await waitForCondition('first job started', () => startedIds.includes('j1'), {
			budget: 1_000,
			interval: 5,
		})
		listeners[0]?.(
			new MessageEvent('message', {
				data: { id: 'r1', command: 'abort' },
			}),
		)
		await waitForCondition('aborted job reply', () => posted.length >= 1, {
			budget: 1_000,
			interval: 5,
		})
		expect(posted[0]).toEqual({ id: 'r1', ok: false, error: 'aborted' })
		expect(abortedIds).toEqual(['j1'])

		listeners[0]?.(
			new MessageEvent('message', {
				data: { id: 'r2', job: 'j2', command: 'run', input: 5 },
			}),
		)
		await waitForCondition('second job reply', () => posted.length >= 2, {
			budget: 1_000,
			interval: 5,
		})
		expect(posted[1]).toEqual({ id: 'r2', ok: true, value: 5 })

		listeners[0]?.(
			new MessageEvent('message', {
				data: { id: 'r2', command: 'abort' },
			}),
		)
		listeners[0]?.(
			new MessageEvent('message', {
				data: { id: 'r3', job: 'j3', command: 'run', input: 6 },
			}),
		)
		await waitForCondition('third job reply', () => posted.length >= 3, {
			budget: 1_000,
			interval: 5,
		})
		expect(posted[2]).toEqual({ id: 'r3', ok: true, value: 6 })
		expect(listeners.length).toBe(1)
		expect(abortedIds).toEqual(['j1'])
	})
})
