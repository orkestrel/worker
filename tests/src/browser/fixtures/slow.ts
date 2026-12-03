import { isNumber } from '@orkestrel/contract'
import { serveWebWorker } from '@src/browser'

serveWebWorker<number, number>({
	input: isNumber,
	handler: (ms, { signal }) =>
		new Promise<number>((resolve, reject) => {
			if (signal.aborted) {
				reject(signal.reason instanceof Error ? signal.reason : new Error('aborted'))
				return
			}
			const timer = setTimeout(() => resolve(ms), ms)
			signal.addEventListener(
				'abort',
				() => {
					clearTimeout(timer)
					reject(signal.reason instanceof Error ? signal.reason : new Error('aborted'))
				},
				{ once: true },
			)
		}),
})
