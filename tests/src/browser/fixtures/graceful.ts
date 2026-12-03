import { isNumber } from '@orkestrel/contract'
import { serveWebWorker } from '@src/browser'

// Answers each job with this worker's identity after `ms` milliseconds and rejects as soon as
// its signal aborts, so an aborted job's reply arrives inside the grace window and a test can
// tell a reused worker from a replacement by the identity it returns.
const identity = crypto.randomUUID()

serveWebWorker<number, string>({
	input: isNumber,
	handler: (ms, { signal }) =>
		new Promise<string>((resolve, reject) => {
			const timer = setTimeout(() => resolve(identity), ms)
			signal.addEventListener(
				'abort',
				() => {
					clearTimeout(timer)
					reject(new Error('aborted'))
				},
				{ once: true },
			)
		}),
})
