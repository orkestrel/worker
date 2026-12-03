import { isNumber } from '@orkestrel/contract'
import { serveWebWorker } from '@src/browser'

serveWebWorker<number, number>({
	input: isNumber,
	handler: (value) => value * 2,
})
