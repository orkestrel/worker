import { describe, expect, it } from 'vitest'
import { isNumber } from '@orkestrel/contract'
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
})
