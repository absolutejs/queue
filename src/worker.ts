import { NonRetryableJobError } from './errors';
import { Compile } from 'typebox/compile';
import { ABS_ATTRS, tracerOrNoop } from '@absolutejs/telemetry';
import { exponentialBackoff } from './backoff';
import {
	DEFAULT_CONCURRENCY,
	DEFAULT_LEASE_MS,
	DEFAULT_POLL_INTERVAL_MS
} from './constants';
import type {
	CreateQueueWorkerOptions,
	Job,
	JobMap,
	FailOptions,
	QueueWorker,
	QueueWorkerMetrics
} from './types';
import {
	collectPayloadIssues,
	QueueHandlerTimeoutError,
	QueuePayloadValidationError,
	type JobValidators
} from './validation';
import {
	queueFailureKind,
	watchQueueCalls,
	type QueueFailureKind
} from './healthLog';

import { executeProtected } from './attempt';
export const createQueueWorker = <Jobs extends JobMap>({
	backoff = exponentialBackoff(),
	concurrency = DEFAULT_CONCURRENCY,
	handlerTimeoutMs,
	leaseMs = DEFAULT_LEASE_MS,
	onError,
	pollIntervalMs = DEFAULT_POLL_INTERVAL_MS,
	registry,
	retrySafe,
	shutdownMs = 5000,
	requireClaimFencing = false,
	requireKindFiltering = false,
	store: givenStore,
	tracerProvider,
	workerId = crypto.randomUUID()
}: CreateQueueWorkerOptions<Jobs>): QueueWorker => {
	// Every store call is recorded for `queue_store` (wrapping twice records
	// once, so a store the plugin already watches isn't counted twice).
	const store = watchQueueCalls('store', givenStore);
	const fenced = Boolean(store.completeClaim && store.failClaim);
	if (requireClaimFencing && !fenced)
		throw new Error(
			'This worker requires a store with atomic claim fencing'
		);
	if (requireKindFiltering && !store.supportsKindFiltering)
		throw new Error(
			'This worker requires a store with atomic job kind filtering'
		);
	const attemptsStore = store.protectedJobs;
	if (attemptsStore) {
		if (
			retrySafe !== undefined ||
			!fenced ||
			!store.supportsKindFiltering ||
			![
				attemptsStore.start,
				attemptsStore.renew,
				attemptsStore.confirm,
				attemptsStore.hold
			].every((f) => typeof f === 'function') ||
			!Number.isSafeInteger(leaseMs) ||
			leaseMs < 30 ||
			leaseMs > 2147483647 ||
			!Number.isSafeInteger(concurrency) ||
			concurrency < 1 ||
			concurrency > 1000 ||
			!Number.isSafeInteger(shutdownMs) ||
			shutdownMs < 1 ||
			shutdownMs > 2147483647 ||
			!Number.isSafeInteger(pollIntervalMs) ||
			pollIntervalMs < 1 ||
			pollIntervalMs > 2147483647
		)
			throw Error('Invalid protected worker');
	} else if (retrySafe !== 'read-only' && retrySafe !== 'durable-idempotency')
		throw Error(
			'Use a protected job store or explicitly classify every handler on a separate retry-safe worker'
		);
	const controllers = new Set<AbortController>();
	let uncertain = 0;
	// 0.2.0: OTel tracer (noop when tracerProvider unset).
	const tracer = tracerOrNoop(tracerProvider, '@absolutejs/queue');
	const resolveTimeoutMs = (kind: keyof Jobs & string) =>
		typeof handlerTimeoutMs === 'function'
			? handlerTimeoutMs(kind)
			: handlerTimeoutMs;
	let running = false;
	let active = 0;
	let claiming = 0;
	let reserved = 0;
	let polling = 0;
	let stopGeneration = 0;
	let timer: ReturnType<typeof setTimeout> | undefined;
	// 0.1.0: operator-shaped metrics + drain state. All counters are
	// cumulative since createQueueWorker().
	let draining = false;
	let runs = 0;
	let completed = 0;
	let failed = 0;
	let retried = 0;
	let deadLettered = 0;
	let polls = 0;
	let reaped = 0;
	let lastTickMs = 0;
	let lostClaims = 0,
		tickErrors = 0,
		lastTickFailed = false;
	// 0.11.0: when the loop last finished a poll, and how it is failing.
	let lastPollAt: number | null = null;
	let failedPollsInRow = 0;
	let lastPollError: string | null = null;
	let lastPollErrorKind: QueueFailureKind | null = null;
	const attempts = new Set<{ start: number }>();
	const reads = new Set<{ start: number }>();
	// Concurrent store reads can finish in a different order than they started.
	const oldest = (set: typeof reads) => {
		const now = performance.now();
		let start = now;
		for (const attempt of set) start = Math.min(start, attempt.start);
		return Math.floor(now - start);
	};
	const accepted = (ok: boolean) => {
		if (!ok) lostClaims++;
		return ok;
	};
	const kinds = () =>
		registry
			.kinds()
			.filter((kind) => registry.getHandler(kind))
			.map(String);

	// Compile a validator per kind so a job whose persisted payload no longer
	// matches the schema (stale data, schema drift) is dead-lettered instead of
	// crashing the handler.
	const validators: JobValidators = new Map();
	for (const kind of registry.kinds()) {
		const schema = registry.getSchema(kind);
		if (schema) validators.set(String(kind), Compile(schema));
	}

	const runJob = async (job: Job<Jobs>) => {
		if (fenced && !job.claimToken)
			throw new Error(
				'The fenced store returned a job without a claim token'
			);
		const complete = async () => {
			if (fenced)
				return accepted(
					await store.completeClaim!(job.id, job.claimToken!)
				);
			await store.complete(job.id);
			return true;
		};
		const attempt = job.attempts + 1;
		const fail = async (options: FailOptions) => {
			if (fenced)
				return accepted(
					await store.failClaim!(job.id, job.claimToken!, options)
				);
			await store.fail(job.id, options);
			return true;
		};
		// 0.2.0: per-job span. The span lifetime IS the job's handler
		// invocation — fail / retry / dead-letter all reflected in
		// status + recorded exception.
		const span = tracer.startSpan('queue.runJob', {
			attributes: {
				[ABS_ATTRS.jobAttempt]: job.attempts,
				[ABS_ATTRS.jobId]: job.id,
				[ABS_ATTRS.jobKind]: String(job.kind),
				[ABS_ATTRS.jobMaxAttempts]: job.maxAttempts,
				[ABS_ATTRS.workerId]: workerId
			}
		});
		runs += 1;
		try {
			const handler = registry.getHandler(job.kind);
			if (!handler) {
				const error = new Error(
					`No handler registered for kind "${String(job.kind)}"`
				);
				if (
					!(await fail({
						dead: true,
						error: error.message
					}))
				)
					return;
				failed += 1;
				deadLettered += 1;
				onError?.(error, job, { attempt, status: 'dead' });

				return;
			}

			const issues = collectPayloadIssues(
				validators.get(String(job.kind)),
				job.payload
			);
			if (issues) {
				if (
					!(await fail({
						dead: true,
						error: `Payload validation failed: ${issues.join('; ')}`
					}))
				)
					return;
				failed += 1;
				deadLettered += 1;
				onError?.(
					new QueuePayloadValidationError(String(job.kind), issues),
					job,
					{ attempt, status: 'dead' }
				);

				return;
			}

			const controller = new AbortController();
			const timeoutMs = resolveTimeoutMs(job.kind as keyof Jobs & string);
			if (attemptsStore) {
				if (
					timeoutMs !== undefined &&
					(!Number.isSafeInteger(timeoutMs) ||
						timeoutMs <= 0 ||
						timeoutMs > 2147483647)
				)
					throw Error('Invalid protected handler timeout');
				controllers.add(controller);
				try {
					const ok = await executeProtected(
						attemptsStore,
						job.id,
						job.claimToken!,
						leaseMs,
						timeoutMs,
						controller,
						async (operation) => {
							await handler(job.payload, {
								operation,
								claimToken: job.claimToken,
								attempts: job.attempts,
								id: job.id,
								kind: job.kind,
								maxAttempts: job.maxAttempts,
								signal: controller.signal
							});
						}
					);
					if (ok) {
						completed++;
						span.setStatus({ code: 1 });
					} else {
						uncertain++;
						failed++;
						span.setStatus({
							code: 2,
							message: 'Reconcile protected job'
						});
						onError?.(
							Error('Protected job requires reconciliation')
						);
					}
				} finally {
					controllers.delete(controller);
				}
				return;
			}
			let timeoutTimer: ReturnType<typeof setTimeout> | undefined;
			try {
				const run = handler(job.payload, {
					claimToken: job.claimToken,
					attempts: job.attempts,
					id: job.id,
					kind: job.kind,
					maxAttempts: job.maxAttempts,
					signal: controller.signal
				});
				// Bound the WORKER's wait: on timeout, abort the handler's signal
				// (so a cooperating handler stops its in-flight work) and reject so
				// the job falls through to the normal retry / dead-letter path —
				// freeing the worker slot instead of holding it for the full lease.
				if (timeoutMs !== undefined && timeoutMs > 0) {
					await Promise.race([
						run,
						new Promise<never>((_resolve, reject) => {
							timeoutTimer = setTimeout(() => {
								controller.abort();
								reject(
									new QueueHandlerTimeoutError(
										String(job.kind),
										timeoutMs
									)
								);
							}, timeoutMs);
						})
					]);
				} else {
					await run;
				}
				if (!(await complete())) return;
				completed += 1;
				span.setStatus({ code: 1 /* OK */ });
			} catch (error) {
				const message =
					error instanceof Error ? error.message : String(error);

				const isDead =
					error instanceof NonRetryableJobError ||
					attempt >= job.maxAttempts;
				const retryAt = isDead
					? undefined
					: Date.now() + backoff(attempt);
				if (retryAt === undefined) {
					if (!(await fail({ dead: true, error: message }))) return;
					failed += 1;
					deadLettered += 1;
				} else {
					if (
						!(await fail({
							error: message,
							retryAt
						}))
					)
						return;
					retried += 1;
				}

				// 0.2.0: span captures the handler's exception. Status
				// code is ERROR for both retryable + dead-lettered outcomes
				// — the trace records that THIS attempt failed; downstream
				// retries get their own span on the next run.
				span.recordException(error);
				span.setStatus({
					code: 2 /* ERROR */,
					message
				});

				onError?.(
					error,
					job,
					retryAt === undefined
						? { attempt, status: 'dead' }
						: { attempt, status: 'retrying', retryAt }
				);
			} finally {
				if (timeoutTimer) clearTimeout(timeoutTimer);
			}
		} finally {
			// 0.2.0: end the span on every exit path — handler-not-
			// found early return, validation-failed early return,
			// successful completion, and caught handler exceptions.
			span.end();
		}
	};

	// `wait`: runOnce waits for the jobs it claimed. The automatic loop does
	// not: it starts them and keeps polling, so a slot a finished job frees
	// is filled at the next poll instead of after the whole batch (0.11.1).
	const tick = async (wait = true) => {
		const tickStart = Date.now();
		const generation = stopGeneration;
		polls += 1;
		polling += 1;
		const read = { start: performance.now() };
		reads.add(read);
		try {
			reaped += await store.reapStuck({ leaseMs, now: tickStart });
			const capacity =
				draining || generation !== stopGeneration
					? 0
					: concurrency - active - reserved;
			if (capacity <= 0) return 0;
			claiming += 1;
			reserved += capacity;
			let claimed;
			try {
				claimed = await store.claimDue({
					...(attemptsStore ? { leaseMs } : {}),
					kinds: kinds(),
					limit: capacity,
					now: tickStart,
					workerId
				});
			} finally {
				claiming -= 1;
				reserved -= capacity;
			}
			// Register handlers in the same synchronous continuation that clears
			// claiming, so drain observers never see an idle gap after a claim.
			reads.delete(read);
			const started = claimed.map(async (job) => {
				if (
					attemptsStore &&
					(generation !== stopGeneration || draining)
				)
					return;
				active += 1;
				const attempt = { start: read.start };
				attempts.add(attempt);
				try {
					await runJob(job);
				} finally {
					attempts.delete(attempt);
					active -= 1;
				}
			});
			if (wait) await Promise.all(started);
			else
				started.forEach((run, index) =>
					run.catch((error: unknown) =>
						onError?.(error, claimed[index])
					)
				);
			lastTickFailed = false;
			failedPollsInRow = 0;
			return claimed.length;
		} catch (error) {
			tickErrors++;
			lastTickFailed = true;
			failedPollsInRow++;
			lastPollError =
				error instanceof Error ? error.message : String(error);
			lastPollErrorKind = queueFailureKind(error);
			throw error;
		} finally {
			reads.delete(read);
			polling -= 1;
			lastTickMs = Date.now() - tickStart;
			lastPollAt = Date.now();
		}
	};

	const loop = async () => {
		if (!running) return;

		try {
			await tick(false);
		} catch (error) {
			onError?.(error);
		} finally {
			if (running) timer = setTimeout(loop, pollIntervalMs);
		}
	};

	const metrics = (): QueueWorkerMetrics => ({
		active,
		capacity: concurrency,
		claiming,
		completed,
		deadLettered,
		draining,
		failed,
		failedPollsInRow,
		lastPollAt,
		lastPollError,
		lastPollErrorKind,
		lastTickMs,
		leaseMs,
		lostClaims,
		oldestActiveMs: oldest(attempts),
		oldestPollMs: oldest(reads),
		pollIntervalMs,
		polls,
		reaped,
		retried,
		runs,
		running
	});

	return {
		diagnostics: () => {
			const {
				active,
				capacity,
				completed,
				deadLettered,
				draining,
				polls,
				reaped,
				retried
			} = metrics();
			return {
				package: '@absolutejs/queue',
				kind: 'queue-worker',
				...(attemptsStore
					? {
							execution: attemptsStore.durable
								? ('protected' as const)
								: ('synthetic' as const),
							uncertain
						}
					: { execution: retrySafe }),
				contract: 1,
				observedAt: Date.now(),
				mode: running
					? 'automatic'
					: stopGeneration
						? 'stopped'
						: 'manual',
				handlers: kinds().length,
				active,
				capacity,
				completed,
				deadLettered,
				draining,
				polls,
				reaped,
				retried,
				leaseMs,
				oldestActiveMs: oldest(attempts),
				oldestPollMs: oldest(reads),
				pendingPolls: reads.size,
				lostClaims,
				tickErrors,
				lastTickFailed
			};
		},
		drain: () => {
			draining = true;
		},
		metrics,
		resume: () => {
			draining = false;
		},
		runOnce: () => tick(),
		start: () => {
			if (running) return;
			running = true;
			timer = setTimeout(loop, 0);
		},
		stop: async () => {
			running = false;
			stopGeneration += 1;
			if (timer) clearTimeout(timer);
			const until = performance.now() + shutdownMs;
			for (const controller of controllers) controller.abort();
			while (polling > 0 || active > 0) {
				if (attemptsStore && performance.now() >= until)
					throw Error(
						'Queue shutdown incomplete. Review durable claims'
					);
				await new Promise((resolve) => setTimeout(resolve, 10));
			}
		}
	};
};
