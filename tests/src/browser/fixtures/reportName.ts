import { serveWebWorker } from '@src/browser'

// Admits any payload and replies with the `name` the worker was constructed with, proving the
// `name` option reaches the `Worker` constructor. An unset name reads as the empty string.
serveWebWorker<unknown, string>({
	input: (_value): _value is unknown => true,
	handler: () => self.name,
})
