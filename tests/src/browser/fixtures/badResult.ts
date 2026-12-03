import { isNumber } from '@orkestrel/contract'
import { serveWebWorker } from '@src/browser'

serveWebWorker<number, string>({
	input: isNumber,
	handler: (value) => `bad-${String(value)}`,
})
