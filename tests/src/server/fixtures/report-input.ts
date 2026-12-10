// A real worker-thread script.
import { serveWorker } from '../../../../src/server/handlers.ts'

// Admits any payload and replies with whether it arrived as `undefined`, proving a job carries an
// `undefined` input through the structured-clone boundary unchanged.
serveWorker({
	input: (value: unknown): value is unknown => typeof value !== 'symbol',
	handler: (value) => (value === undefined ? 'undefined' : 'defined'),
})
