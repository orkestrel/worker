// A real worker-thread script. Uses `parentPort` directly to
// post a STRAY message BEFORE the normal reply, proving the main side's `Job` ignores foreign
// payloads (no `id`, then a non-matching `id`) at the id check in `src/server/Job.ts` and still
// resolves the correct reply for the job. The stray posts run inside the handler so they precede
// the real reply on the same message channel.
import { parentPort } from 'node:worker_threads'
import { serveWorker } from '../../../../src/server/handlers.ts'

serveWorker({
	input: (value: unknown): value is number => typeof value === 'number',
	handler: (value) => {
		if (parentPort === null) throw new Error('worker parent port is unavailable')
		// A message with NO `id` — the `Job` id check in `src/server/Job.ts` ignores it (id mismatch).
		parentPort.postMessage({ noise: true })
		// A well-formed-looking reply for a DIFFERENT id — also ignored (wrong id).
		parentPort.postMessage({ id: 'someone-elses-job', ok: true, value: -999 })
		// The real result follows; `serveWorker` posts it under the correct id, so it resolves.
		return value * 2
	},
})
