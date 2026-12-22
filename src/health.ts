/**
 * `@absolutejs/queue/health` — Queue's own health checks, for
 * `@absolutejs/health`. Each check is described, so a status page can
 * import it from `/readyz/describe`.
 *
 *   const checker = createHealthChecker({
 *     checks: [...createQueueHealthChecks({ worker, store })]
 *   });
 *
 * An empty queue is healthy. Checks read evidence: how late the oldest due
 * job is, whether the poll loop still finishes polls, how many runs fail.
 */
import type { CheckResult, HealthCheckDefinition } from '@absolutejs/health';
import { createQueueLogChecks, type QueueLogCheckOptions } from './logChecks';
import type {
	JobStatus,
	OldestDueJob,
	QueueWorkerDiagnostics,
	QueueWorkerMetrics
} from './types';

export type QueueHealthWorker = {
	diagnostics: () => Pick<QueueWorkerDiagnostics, 'mode'>;
	metrics: () => QueueWorkerMetrics;
};

export type QueueHealthStore = {
	oldestDue?: (now: number) => Promise<OldestDueJob | undefined>;
	countByStatus?: () => Promise<Record<JobStatus, number>>;
};

export type QueueHealthOptions = {
	/** Name shown for the backlog check. Default `'Background jobs'`. */
	title?: string;
	/** Who sees the backlog check. Default `'team'`; use `'public'` when people wait on these jobs. */
	audience?: 'public' | 'team';
	/** Suggested status page heading. */
	group?: string;
	/** A due job this late warns / fails. Default 5 min / 30 min. */
	lateWarnMs?: number;
	lateFailMs?: number;
	/** The window failures are counted over. Default 5 min. */
	windowMs?: number;
	/** Failure share that warns / fails, once at least `minRuns` ran. Default 10 % / 50 % of 5. */
	failures?: { warnRatio?: number; failRatio?: number; minRuns?: number };
	/** A store call this slow counts as hung. Default the lease, at least 30 s. */
	hungAfterMs?: number;
	/** With nothing running, no finished poll for this long means the loop stopped. Default 20 polls, at least 30 s. */
	stalledAfterMs?: number;
	/** Polls failing in a row that fail the worker check. Default 3. */
	failedPollsToFail?: number;
	/** After start, how long a check that cannot know yet passes. Default 1 min. */
	graceMs?: number;
	/** The checks over what the worker, plugin and wake scheduler record
	 *  (`queue_store`, `queue_wakes`). */
	log?: QueueLogCheckOptions;
	/** For tests. */
	now?: () => number;
};

const KIND_WORDS: Record<string, string> = {
	busy: 'the store is out of capacity',
	conflict: 'writes keep colliding',
	credentials: 'the store refuses the app’s credentials',
	down: 'the store can’t be reached',
	full: 'the store is out of space',
	invalid: 'the store returned data Queue can’t use',
	permission: 'the store refuses the app’s role',
	readonly: 'the store only accepts reads',
	schema: 'the store’s tables are missing or out of date',
	timeout: 'the store doesn’t answer in time'
};
/* The error's text can carry a host, a user or (from an ORM) a job's values:
 * messages say only what kind of failure it was. */
const pollReason = (kind: string | null | undefined) =>
	(kind && KIND_WORDS[kind]) ?? 'an unexpected error';

const SOURCE = '@absolutejs/queue';
const MINUTE = 60_000;

const duration = (ms: number) =>
	ms < MINUTE
		? `${Math.round(ms / 1000)} s`
		: ms < 60 * MINUTE
			? `${Math.round(ms / MINUTE)} min`
			: `${Math.round(ms / (60 * MINUTE))} h`;

const percent = (value: number) => `${Math.round(value * 100)}%`;

type Sample = {
	at: number;
	runs: number;
	failed: number;
	deadLettered: number;
	lostClaims: number;
	reaped: number;
	dead: number | null;
};

export const createQueueHealthChecks = (
	{ store, worker }: { store?: QueueHealthStore; worker?: QueueHealthWorker },
	options: QueueHealthOptions = {}
): HealthCheckDefinition[] => {
	const now = options.now ?? Date.now;
	const createdAt = now();
	const graceMs = options.graceMs ?? MINUTE;
	const windowMs = options.windowMs ?? 5 * MINUTE;
	const lateWarnMs = options.lateWarnMs ?? 5 * MINUTE;
	const lateFailMs = options.lateFailMs ?? 30 * MINUTE;
	const failedPollsToFail = options.failedPollsToFail ?? 3;
	const limits = {
		failRatio: 0.5,
		minRuns: 5,
		warnRatio: 0.1,
		...options.failures
	};
	const grace = (result: CheckResult): CheckResult =>
		result.status !== 'pass' && now() - createdAt < graceMs
			? {
					message: `starting: ${result.message ?? result.status}`,
					observed: { ...result.observed, wouldBe: result.status },
					status: 'pass'
				}
			: result;

	const checks: HealthCheckDefinition[] = [];

	if (worker !== undefined) {
		checks.push({
			check: () => {
				const { mode } = worker.diagnostics();
				const metrics = worker.metrics();
				const at = now();
				const observed = {
					active: metrics.active,
					failedPollsInRow: metrics.failedPollsInRow,
					lastPollErrorKind: metrics.lastPollErrorKind ?? null,
					lastPollAt: metrics.lastPollAt,
					mode,
					oldestPollMs: metrics.oldestPollMs
				};
				if (mode === 'disabled')
					return {
						message: 'this process does not run jobs',
						observed,
						status: 'pass'
					};
				if (mode === 'manual')
					return {
						message: 'runs jobs on demand (runOnce)',
						observed,
						status: 'pass'
					};
				if (mode === 'stopped')
					return {
						message: 'the worker was stopped',
						observed,
						status: 'fail'
					};
				// A store call that never returns holds the loop forever.
				const hungAfter =
					options.hungAfterMs ?? Math.max(metrics.leaseMs, 30_000);
				if (metrics.oldestPollMs >= hungAfter)
					return grace({
						message: `a store call has not returned for ${duration(metrics.oldestPollMs)}`,
						observed,
						status: 'fail'
					});
				if (metrics.failedPollsInRow >= failedPollsToFail)
					return grace({
						message: `${metrics.failedPollsInRow} polls failed in a row: ${pollReason(metrics.lastPollErrorKind)}`,
						observed,
						status: 'fail'
					});
				// Idle, nothing in flight, and no poll finished lately: the loop stopped.
				const stalledAfter =
					options.stalledAfterMs ??
					Math.max(30_000, metrics.pollIntervalMs * 20);
				const since =
					metrics.lastPollAt === null
						? at - createdAt
						: at - metrics.lastPollAt;
				if (
					metrics.active === 0 &&
					metrics.oldestPollMs === 0 &&
					since >= stalledAfter
				)
					return grace({
						message: `no poll has finished for ${duration(since)}`,
						observed,
						status: 'fail'
					});
				if (metrics.failedPollsInRow > 0)
					return {
						message: `the last poll failed: ${pollReason(metrics.lastPollErrorKind)}`,
						observed,
						status: 'warn'
					};
				return {
					message: `polling every ${duration(metrics.pollIntervalMs)}, ${metrics.active} of ${metrics.capacity} running`,
					observed,
					status: 'pass'
				};
			},
			describe: {
				audience: 'team',
				impact: 'partial_outage',
				source: SOURCE,
				summary: 'This process stopped picking up jobs.',
				title: 'Queue worker'
			},
			kind: 'readiness',
			name: 'queue_worker'
		});

		checks.push({
			check: () => {
				const { active, capacity, leaseMs, oldestActiveMs } =
					worker.metrics();
				const observed = { active, capacity, leaseMs, oldestActiveMs };
				if (oldestActiveMs >= leaseMs)
					return {
						message: `a job has run ${duration(oldestActiveMs)}, past its ${duration(leaseMs)} lease: another worker may run it again`,
						observed,
						status: 'fail'
					};
				if (oldestActiveMs >= leaseMs * 0.8)
					return {
						message: `a job has run ${duration(oldestActiveMs)} of its ${duration(leaseMs)} lease`,
						observed,
						status: 'warn'
					};
				return {
					message:
						active === 0
							? 'no job running'
							: `longest job ${duration(oldestActiveMs)}`,
					observed,
					status: 'pass'
				};
			},
			describe: {
				audience: 'team',
				impact: 'degraded',
				source: SOURCE,
				summary:
					'A job is running past its lease and may run twice; set handlerTimeoutMs or a longer leaseMs.',
				title: 'Queue job lease'
			},
			kind: 'readiness',
			name: 'queue_lease'
		});
	}

	if (store?.oldestDue !== undefined) {
		const oldestDue = store.oldestDue;
		const title = options.title ?? 'Background jobs';
		checks.push({
			check: async () => {
				const at = now();
				const [job, counts] = await Promise.all([
					oldestDue(at),
					store.countByStatus?.()
				]);
				const observed = {
					oldestDue: job ?? null,
					pending: counts?.pending ?? null
				};
				if (job === undefined)
					return {
						message: 'no job is waiting',
						observed,
						status: 'pass'
					};
				const late = at - job.runAt;
				const status =
					late >= lateFailMs
						? 'fail'
						: late >= lateWarnMs
							? 'warn'
							: 'pass';
				const waiting =
					counts === undefined ? '' : ` (${counts.pending} pending)`;
				return grace({
					message: `the oldest due job (${job.kind}) has waited ${duration(late)}${waiting}`,
					observed: { ...observed, lateMs: late },
					status
				});
			},
			describe: {
				audience: options.audience ?? 'team',
				group: options.group,
				impact: 'degraded',
				source: SOURCE,
				summary: 'Emails, imports and other background work run late.',
				title
			},
			kind: 'readiness',
			name: 'queue_backlog'
		});
	}

	if (worker !== undefined || store?.countByStatus !== undefined) {
		const samples: Sample[] = [];
		checks.push({
			check: async () => {
				const at = now();
				const metrics = worker?.metrics();
				const counts = await store?.countByStatus?.();
				samples.push({
					at,
					dead: counts?.dead ?? null,
					deadLettered: metrics?.deadLettered ?? 0,
					failed: metrics?.failed ?? 0,
					lostClaims: metrics?.lostClaims ?? 0,
					reaped: metrics?.reaped ?? 0,
					runs: metrics?.runs ?? 0
				});
				while (
					samples.length > 1 &&
					(samples[1]?.at ?? at) <= at - windowMs
				)
					samples.shift();
				const first = samples[0];
				const last = samples.at(-1);
				if (first === undefined || last === undefined)
					return { message: 'no samples', status: 'pass' };
				const runs = last.runs - first.runs;
				const failed = last.failed - first.failed;
				const deadLettered = last.deadLettered - first.deadLettered;
				const lost = last.lostClaims - first.lostClaims;
				const reaped = last.reaped - first.reaped;
				const newDead =
					first.dead === null || last.dead === null
						? 0
						: Math.max(0, last.dead - first.dead);
				const ratio = runs === 0 ? 0 : failed / runs;
				const observed = {
					dead: last.dead,
					deadLettered,
					failed,
					lost,
					newDead,
					ratio,
					reaped,
					runs,
					windowMs: at - first.at
				};
				if (runs >= limits.minRuns && ratio >= limits.failRatio)
					return {
						message: `${failed} of ${runs} runs failed (${percent(ratio)})`,
						observed,
						status: 'fail'
					};
				const notes: string[] = [];
				if (runs >= limits.minRuns && ratio >= limits.warnRatio)
					notes.push(
						`${failed} of ${runs} runs failed (${percent(ratio)})`
					);
				const gaveUp = Math.max(deadLettered, newDead);
				if (gaveUp > 0)
					notes.push(
						`${gaveUp} job(s) gave up after their last attempt`
					);
				if (lost > 0)
					notes.push(
						`${lost} job(s) finished after losing their claim and may have run twice`
					);
				if (reaped > 0)
					notes.push(
						`${reaped} job(s) were taken back from a worker that stopped mid-job`
					);
				if (notes.length > 0)
					return {
						message: notes.join('; '),
						observed,
						status: 'warn'
					};
				return {
					message:
						runs === 0
							? 'no runs in the window'
							: `${failed} of ${runs} runs failed`,
					observed,
					status: 'pass'
				};
			},
			describe: {
				audience: 'team',
				impact: 'degraded',
				source: SOURCE,
				summary: 'Jobs are failing, giving up, or running twice.',
				title: 'Queue failures'
			},
			kind: 'readiness',
			name: 'queue_failures'
		});
	}

	checks.push(
		...createQueueLogChecks({
			...options.log,
			grace,
			group: options.group,
			now
		})
	);

	return checks;
};

export * from './healthLog';
export type { QueueLogCheckName, QueueLogCheckOptions } from './logChecks';
