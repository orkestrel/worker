import { serveWebWorker } from '@src/browser'

// Admits any payload and replies with whether it arrived as `undefined`, proving a job carries an
// `undefined` input through the structured-clone boundary unchanged.
serveWebWorker<unknown, string>({
	input: (_value): _value is unknown => true,
	handler: (value) => (value === undefined ? 'undefined' : 'defined'),
})
