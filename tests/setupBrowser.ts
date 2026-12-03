import { isRecord } from '@orkestrel/contract'

/** Resolves a browser worker fixture URL relative to the test fixtures directory. */
export function buildBrowserFixtureURL(name: string): URL {
	return new URL(`./src/browser/fixtures/${name}`, import.meta.url)
}

/** Checks whether a value is a structured `{ sum, buffer }` reply payload from `transferEcho`. */
export function isTransferReply(
	value: unknown,
): value is { readonly sum: number; readonly buffer: ArrayBuffer } {
	if (!isRecord(value)) return false
	return typeof value.sum === 'number' && value.buffer instanceof ArrayBuffer
}

/** Checks whether a value is an `ArrayBuffer` payload accepted by `transferEcho`. */
export function isArrayBufferPayload(value: unknown): value is ArrayBuffer {
	return value instanceof ArrayBuffer
}
