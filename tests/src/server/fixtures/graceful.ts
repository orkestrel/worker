// A real worker-thread script.
import { threadId } from 'node:worker_threads'
import { serveWorker } from '../../../../src/server/handlers.ts'

// Cooperative: answers each job with the thread's own `threadId` after `|value|` milliseconds
// and rejects as soon as its signal aborts, so an aborted job's reply arrives inside the grace
// window and a test can tell a reused thread from a replacement. A NEGATIVE input instead exits
// the thread when the abort arrives, so the job observes `exit` while it drains.
serveWorker({
	input: (value: unknown): value is number => typeof value === 'number',
	handler: (value, { signal }) =>
		new Promise<number>((resolve, reject) => {
			const timer = setTimeout(() => resolve(threadId), Math.abs(value))
			signal.addEventListener(
				'abort',
				() => {
					clearTimeout(timer)
					if (value < 0) process.exit(1)
					reject(new Error('aborted'))
				},
				{ once: true },
			)
		}),
})
