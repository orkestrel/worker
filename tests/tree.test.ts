import type { TLACase } from '@orkestrel/test'
import { describe, expect, it } from 'vitest'
import {
	appendMatrixConflict,
	buildMatrixSubjects,
	dropMatrixRow,
	executeScenarios,
	filterMatrixDistinct,
	filterMatrixRows,
	renderMatrixFindings,
	renderTLAFindings,
	replaceMatrixOutcome,
	replaceMatrixRow,
	replaceMatrixWhy,
	resolveRoot,
	scanMatrix,
	scanMatrixCases,
	scanMatrixIdle,
	scanMatrixSilent,
	scanMatrixSpoken,
	scanMatrixTransitions,
	scanMatrixUnlisted,
} from '@orkestrel/test'
import {
	listTLASpecs,
	readMatrices,
	readMatrix,
	readTLASpec,
	scanTLA,
	scanTLACitations,
} from '@orkestrel/test/server'
import * as tla from 'tla'
import {
	buildJobMatrixCases,
	createThreadScenarioContext,
	createWorkerScenarioContext,
	JOB_INBOUND_EVENTS,
	JOB_SIGNAL_STATES,
	JOB_SPOKEN_PATTERNS,
	JOB_THREAD_STATES,
	THREAD_LIFECYCLE_EVENTS,
	THREAD_LIFECYCLE_STATES,
	THREAD_SCENARIOS,
	THREAD_SPOKEN_PATTERNS,
	TLA_CASES,
	TLA_FIXTURES_DIRECTORY,
	WORKER_LIFECYCLE_EVENTS,
	WORKER_LIFECYCLE_STATES,
	WORKER_SCENARIOS,
	WORKER_SPOKEN_PATTERNS,
	WORKSPACE_ROOT,
} from './setupServer.js'

const MATRIX_DIRECTORY = new URL('tests/fixtures/matrices/', resolveRoot(import.meta))

describe('decision and transition matrices', () => {
	it('reads every matrix file cleanly with zero structural or static conflict findings', () => {
		const matrices = readMatrices(MATRIX_DIRECTORY)
		expect(matrices.map((matrix) => matrix.scope)).toEqual(['job', 'thread', 'worker'])
		for (const matrix of matrices) {
			expect(renderMatrixFindings(scanMatrix(matrix))).toBe('')
		}
	})

	it('grounds every rationale sentence in worker, thread, and job matrices', () => {
		const worker = readMatrix(MATRIX_DIRECTORY, 'worker')
		const thread = readMatrix(MATRIX_DIRECTORY, 'thread')
		const job = readMatrix(MATRIX_DIRECTORY, 'job')
		expect(renderMatrixFindings(scanMatrixSpoken(worker, WORKER_SPOKEN_PATTERNS))).toBe('')
		expect(renderMatrixFindings(scanMatrixSpoken(thread, THREAD_SPOKEN_PATTERNS))).toBe('')
		expect(renderMatrixFindings(scanMatrixSpoken(job, JOB_SPOKEN_PATTERNS))).toBe('')
	})

	it('proves the worker lifecycle transition table and executes live scenarios', async () => {
		const matrix = readMatrix(MATRIX_DIRECTORY, 'worker')
		expect(
			renderMatrixFindings(
				scanMatrixTransitions(matrix, {
					states: WORKER_LIFECYCLE_STATES,
					events: WORKER_LIFECYCLE_EVENTS,
					initial: ['running'],
					terminal: ['destroyed'],
					time: 'today',
				}),
			),
		).toBe('')
		expect(renderMatrixFindings(scanMatrixUnlisted(matrix, 'from', WORKER_LIFECYCLE_STATES))).toBe(
			'',
		)
		expect(renderMatrixFindings(scanMatrixUnlisted(matrix, 'event', WORKER_LIFECYCLE_EVENTS))).toBe(
			'',
		)
		const subjects = buildMatrixSubjects({
			from: WORKER_LIFECYCLE_STATES,
			event: WORKER_LIFECYCLE_EVENTS,
		})
		expect(renderMatrixFindings(scanMatrixIdle(matrix, subjects, 'today'))).toBe('')
		await executeScenarios(WORKER_SCENARIOS, createWorkerScenarioContext)
	})

	it('proves the thread lifecycle transition table and executes live scenarios', async () => {
		const matrix = readMatrix(MATRIX_DIRECTORY, 'thread')
		expect(
			renderMatrixFindings(
				scanMatrixTransitions(matrix, {
					states: THREAD_LIFECYCLE_STATES,
					events: THREAD_LIFECYCLE_EVENTS,
					initial: ['spawning'],
					terminal: ['dead'],
					time: 'today',
				}),
			),
		).toBe('')
		expect(renderMatrixFindings(scanMatrixUnlisted(matrix, 'from', THREAD_LIFECYCLE_STATES))).toBe(
			'',
		)
		expect(renderMatrixFindings(scanMatrixUnlisted(matrix, 'event', THREAD_LIFECYCLE_EVENTS))).toBe(
			'',
		)
		const subjects = buildMatrixSubjects({
			from: THREAD_LIFECYCLE_STATES,
			event: THREAD_LIFECYCLE_EVENTS,
		})
		expect(renderMatrixFindings(scanMatrixIdle(matrix, subjects, 'today'))).toBe('')
		await executeScenarios(THREAD_SCENARIOS, createThreadScenarioContext)
	})

	it('proves the job matrix against real Job runs with zero idle or silent cells', async () => {
		const matrix = readMatrix(MATRIX_DIRECTORY, 'job')
		expect(renderMatrixFindings(scanMatrixUnlisted(matrix, 'threadState', JOB_THREAD_STATES))).toBe(
			'',
		)
		expect(renderMatrixFindings(scanMatrixUnlisted(matrix, 'signalState', JOB_SIGNAL_STATES))).toBe(
			'',
		)
		expect(renderMatrixFindings(scanMatrixUnlisted(matrix, 'inbound', JOB_INBOUND_EVENTS))).toBe('')

		const cases = filterMatrixDistinct(await buildJobMatrixCases())
		const subjects = cases.map((entry) => entry.subject)
		expect(renderMatrixFindings(scanMatrixCases(matrix, cases, 'today'))).toBe('')
		expect(renderMatrixFindings(scanMatrixIdle(matrix, subjects, 'today'))).toBe('')
		expect(renderMatrixFindings(scanMatrixSilent(matrix, subjects, 'settlement', 'today'))).toBe('')
		expect(renderMatrixFindings(scanMatrixSilent(matrix, subjects, 'threadEvicted', 'today'))).toBe(
			'',
		)
	})

	it('catches planted structural, transition, catalog, idle, silent, and rationale faults', async () => {
		const worker = readMatrix(MATRIX_DIRECTORY, 'worker')
		const job = readMatrix(MATRIX_DIRECTORY, 'job')
		const cases = filterMatrixDistinct(await buildJobMatrixCases())
		const subjects = cases.map((entry) => entry.subject)

		const droppedTransition = dropMatrixRow(worker, 'worker-6')
		expect(
			scanMatrixTransitions(droppedTransition, {
				states: WORKER_LIFECYCLE_STATES,
				events: WORKER_LIFECYCLE_EVENTS,
				initial: ['running'],
				terminal: ['destroyed'],
				time: 'today',
			}),
		).not.toEqual([])

		const terminalExit = replaceMatrixOutcome(worker, 'worker-28', 'to', 'running')
		expect(
			scanMatrixTransitions(terminalExit, {
				states: WORKER_LIFECYCLE_STATES,
				events: WORKER_LIFECYCLE_EVENTS,
				initial: ['running'],
				terminal: ['destroyed'],
				time: 'today',
			}),
		).not.toEqual([])

		const unlistedMatrix = filterMatrixRows(
			worker,
			(row) => !row.checks.some((check) => check.field === 'event' && check.value === 'enqueue'),
		)
		expect(scanMatrixUnlisted(unlistedMatrix, 'event', WORKER_LIFECYCLE_EVENTS)).not.toEqual([])

		const conflicted = appendMatrixConflict(job, 'job-1', 'settlement', 'fulfilled')
		expect(scanMatrix(conflicted)).not.toEqual([])

		const wrongOutcome = replaceMatrixOutcome(job, 'job-3', 'settlement', 'rejected')
		expect(scanMatrixCases(wrongOutcome, cases, 'today')).not.toEqual([])

		const ungrounded = replaceMatrixWhy(job, 'job-1', 'An aborted thread rejects at dispatch.')
		expect(scanMatrixSpoken(ungrounded, JOB_SPOKEN_PATTERNS)).not.toEqual([])

		const silent = filterMatrixRows(job, (row) => row.id !== 'job-1')
		expect(scanMatrixSilent(silent, subjects, 'settlement', 'today')).not.toEqual([])

		const replacedRow = replaceMatrixRow(job, 'job-3', (row) => ({
			...row,
			checks: [...row.checks, { field: 'neverSupplied', comparison: 'equals', value: 'yes' }],
		}))
		expect(scanMatrixIdle(replacedRow, subjects, 'today')).not.toEqual([])
	})
})

describe('TLA-ts concurrency models', () => {
	it('lists every tracked TLA-ts specification 1:1 with TLA_CASES', () => {
		const names = TLA_CASES.map((entry: TLACase) => entry.name)
		expect(listTLASpecs(TLA_FIXTURES_DIRECTORY)).toStrictEqual(
			names.toSorted((left, right) => left.localeCompare(right, 'en')),
		)
	})

	it.for(TLA_CASES)(
		'verifies $name TLA-ts model and negative controls',
		{ timeout: 60_000 },
		async (entry) => {
			const source = readTLASpec(TLA_FIXTURES_DIRECTORY, entry.name)
			expect(renderTLAFindings(scanTLACitations(WORKSPACE_ROOT, entry, source))).toBe('')
			const result = await scanTLA(tla, entry, source)
			expect(renderTLAFindings(result.findings)).toBe('')
			expect(result.distinct).toBeGreaterThan(0)
		},
	)
})
