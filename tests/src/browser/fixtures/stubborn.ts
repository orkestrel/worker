import { isNumber } from '@orkestrel/contract'
import { serveWebWorker } from '@src/browser'

// Ignores its abort signal and answers with this worker's identity after `|ms|` milliseconds, so
// an aborted job outlives any short grace window. A negative input instead throws an uncaught
// error once the abort arrives, raising a worker `error` event while the job drains.
const identity = crypto.randomUUID()

serveWebWorker<number, string>({
	input: isNumber,
	handler: (ms, { signal }) => {
		if (ms < 0) {
			signal.addEventListener(
				'abort',
				() =>
					setTimeout(() => {
						throw new Error('crashed while draining')
					}),
				{ once: true },
			)
		}
		return new Promise<string>((resolve) => setTimeout(() => resolve(identity), Math.abs(ms)))
	},
})
