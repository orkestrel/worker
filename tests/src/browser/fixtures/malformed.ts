import { isRecord } from '@orkestrel/contract'
import { isWebWorkerPort } from '@src/browser'

// A raw module Web Worker protocol fixture. It answers each run envelope with one reply that
// carries the run's own `id` but a malformed `ok` discriminant, so the main side's `BrowserJob`
// must treat it as a malformed reply for its job rather than as stray chatter.
if (!isWebWorkerPort(globalThis)) throw new Error('worker scope is unavailable')
const port = globalThis

port.addEventListener('message', (event) => {
	const message: unknown = event.data
	if (!isRecord(message) || typeof message.id !== 'string' || message.command !== 'run') return
	port.postMessage({ id: message.id, ok: 'malformed' })
})
