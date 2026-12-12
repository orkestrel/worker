import type { JobContext, Reply } from './types.js'
import { holds, isRecord, isString } from '@orkestrel/contract'
import { isQueueSignal } from '@orkestrel/queue'

/**
 * Narrows a value to a {@link JobContext}: a record with a string `id` and an `AbortSignal`.
 *
 * @remarks
 * A total predicate: a throwing accessor or a revoked proxy returns `false`. Extra members, such
 * as a `QueueContext` `attempt`, are accepted. `Job` and `BrowserJob` resolve their `context`
 * option through this guard.
 *
 * @param value - The candidate job context
 * @returns True if the value carries a string `id` and an `AbortSignal` `signal`; false otherwise
 *
 * @example
 * ```ts
 * import { isJobContext } from '@orkestrel/worker'
 *
 * isJobContext({ id: 'job-1', signal: new AbortController().signal }) // true
 * isJobContext({ id: 'job-1' }) // false
 * ```
 */
export function isJobContext(value: unknown): value is JobContext {
	return holds(() => isRecord(value) && isString(value.id) && isQueueSignal(value.signal))
}

/**
 * Narrows an inbound `message` to a {@link Reply} — no assertion.
 *
 * @remarks
 * A total predicate: a record with a string `id` whose `ok` discriminant is well-formed (`true`
 * with a `value` property, or `false` with a string `error`). Anything else is rejected so a
 * dispatch listener can ignore foreign or malformed messages; a throwing accessor or a revoked
 * proxy returns `false`. It narrows one value alone, so a dispatcher correlates the narrowed
 * reply by its own `id`. `Job` and `BrowserJob` filter inbound messages with it.
 *
 * @param value - The inbound message to narrow
 * @returns True if the value is a well-formed reply; false otherwise
 *
 * @example
 * ```ts
 * import { isReply } from '@orkestrel/worker'
 *
 * isReply({ id: 'job-1', ok: true, value: 42 }) // true
 * isReply({ id: 'job-1', ok: false, error: 'failed' }) // true
 * isReply({ id: 'job-1', ok: true }) // false
 * ```
 */
export function isReply(value: unknown): value is Reply {
	return holds(
		() =>
			isRecord(value) &&
			isString(value.id) &&
			(value.ok === true ? 'value' in value : value.ok === false && isString(value.error)),
	)
}
