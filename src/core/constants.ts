/**
 * Describes the accepted range of a job `grace` option for `ContractError` refusals.
 *
 * @remarks
 * A `grace` is the milliseconds an aborted job waits for its worker to answer the cooperative
 * abort before terminating it: a safe integer in `0..2_147_483_647`, the range
 * `isQueueTimeout` accepts. `Job`, `NodeWorker`, `BrowserJob`, and `WebWorker` pass this text
 * as the `limit` of their `grace` option field.
 *
 * @example
 * ```ts
 * import { GRACE_LIMIT } from '@orkestrel/worker'
 *
 * GRACE_LIMIT // 'a safe integer in 0..2147483647'
 * ```
 */
export const GRACE_LIMIT = 'a safe integer in 0..2147483647'
