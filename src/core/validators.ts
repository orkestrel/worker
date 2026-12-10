import type { QueueContext } from '@orkestrel/queue'
import { holds, isRecord, isString } from '@orkestrel/contract'
import { isQueueSignal } from '@orkestrel/queue'

/**
 * Narrows a value to a {@link QueueContext}: a record with a string `id` and an `AbortSignal`.
 *
 * @remarks
 * A total predicate: a throwing accessor or a revoked proxy returns `false`. `Job` and
 * `BrowserJob` resolve their `context` option through this guard.
 *
 * @param value - The candidate queue context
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
export function isJobContext(value: unknown): value is QueueContext {
	return holds(() => isRecord(value) && isString(value.id) && isQueueSignal(value.signal))
}
