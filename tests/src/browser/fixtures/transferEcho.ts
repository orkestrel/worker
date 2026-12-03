import { serveWebWorker } from '@src/browser'

serveWebWorker<ArrayBuffer, { readonly sum: number; readonly buffer: ArrayBuffer }>({
	input: (value): value is ArrayBuffer => value instanceof ArrayBuffer,
	handler: (buffer) => {
		const view = new Uint8Array(buffer)
		const sum = view.reduce((acc, v, i) => {
			const doubled = (v * 2) & 0xff
			view[i] = doubled
			return acc + v
		}, 0)
		return { sum, buffer }
	},
	transfer: (result) => [result.buffer],
})
