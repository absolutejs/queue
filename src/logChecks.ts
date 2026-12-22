/**
 * Checks over what the worker, the plugin and the wake scheduler record in the
 * Queue health log (`./healthLog`). Each part (a store method, a wake id) is
 * judged by itself. Refused credentials or missing tables fail at once;
 * anything else fails after `failAfter` in a row or when half of at least five
 * calls fail, and warns on any failure in the window.
 */
import type {
	CheckResult,
	HealthCheckDefinition,
	HealthDescription,
	HealthStatus
} from '@absolutejs/health';
import {
	queueCounts,
	queueHealthEvents,
	type QueueFailureKind,
	type QueueHealthEvent,
	type QueueHealthSeries
} from './healthLog';

export type QueueLogCheckName = 'queue_store' | 'queue_wakes';

export type QueueLogCheckOptions = {
	/** The window failures are counted over. Default 15 min. */
	windowMs?: number;
	/** Failures in a row that fail a check. Default 3. */
	failAfter?: number;
	/** Leave out checks for parts the app doesn't use. */
	exclude?: readonly QueueLogCheckName[];
	/** Per check: change its title, impact, audience, group or summary. */
	describe?: Partial<Record<QueueLogCheckName, Partial<HealthDescription>>>;
};

const SOURCE = '@absolutejs/queue';
const MINUTE = 60_000;
const BROKEN_SHARE = 0.5;
const ATTEMPTS_TO_JUDGE = 5;
const LASTING: readonly QueueHealthEvent['kind'][] = ['credentials', 'schema'];
const REASONS: Partial<Record<QueueFailureKind, string>> = {
	busy: ': it is rate limiting or out of capacity',
	conflict: ': writes keep colliding',
	credentials: ': it refuses the app’s credentials',
	down: ': it can’t be reached',
	empty: ': nothing received it',
	expired: ': what it holds has expired',
	full: ': it is out of space',
	invalid: ': it returns data Queue can’t use',
	permission: ': it refuses the app’s role',
	readonly: ': it only accepts reads',
	rejected: ': it refuses the request',
	schema: ': its tables are missing or out of date',
	timeout: ': it doesn’t answer in time'
};

const verdict = (
	status: HealthStatus,
	message: string,
	observed: Record<string, unknown>
): CheckResult => ({ message, observed, status });

const failuresInRow = (events: readonly QueueHealthEvent[]) =>
	events.slice(events.findLastIndex((event) => event.ok) + 1);

const times = (count: number) => `${count} ${count === 1 ? 'time' : 'times'}`;

const reason = (events: readonly QueueHealthEvent[]) => {
	const [first] = events;
	return first &&
		first.kind !== 'success' &&
		events.every((event) => event.kind === first.kind)
		? (REASONS[first.kind] ?? '')
		: '';
};

const CHECKS: readonly {
	name: QueueLogCheckName;
	series: QueueHealthSeries;
	description: Omit<HealthDescription, 'source'>;
	failed: string;
	working: string;
}[] = [
	{
		description: {
			audience: 'team',
			impact: 'partial_outage',
			summary:
				'The job store fails, so jobs can’t be added, picked up or finished. Refused credentials or missing tables fail at once.',
			title: 'Queue store'
		},
		failed: 'The job store failed',
		name: 'queue_store',
		series: 'store',
		working: 'The job store answers'
	},
	{
		description: {
			audience: 'team',
			impact: 'degraded',
			summary:
				'Scheduled wakes fail or time out, so the work they start doesn’t run.',
			title: 'Queue wakes'
		},
		failed: 'A wake failed',
		name: 'queue_wakes',
		series: 'wakes',
		working: 'Wakes go out'
	}
];

export const createQueueLogChecks = (
	options: QueueLogCheckOptions & {
		now: () => number;
		grace: (result: CheckResult) => CheckResult;
		group?: string;
	}
): HealthCheckDefinition[] => {
	const windowMs = options.windowMs ?? 15 * MINUTE;
	const failAfter = options.failAfter ?? 3;
	const excluded = new Set(options.exclude ?? []);
	const inWindow = `in the last ${Math.round(windowMs / MINUTE)} min`;

	const judge = (
		series: QueueHealthSeries,
		words: { failed: string; working: string }
	): CheckResult => {
		const since = options.now() - windowMs;
		const events = queueHealthEvents(series).filter(
			(event) => event.at >= since
		);
		const byPart = Map.groupBy(events, (event) => event.key);
		const parts = [...byPart].map(([key, own]) => {
			const counts = queueCounts(series, key, since);
			return {
				counts,
				failures: own.filter((event) => !event.ok),
				key,
				row: failuresInRow(own),
				share: counts.failed / Math.max(1, counts.failed + counts.ok)
			};
		});
		const worst = parts.toSorted((a, b) => b.row.length - a.row.length);
		const observed = {
			failing: parts
				.filter((part) => part.failures.length > 0)
				.map((part) => part.key),
			failures: parts.reduce((sum, part) => sum + part.counts.failed, 0),
			failuresInRow: worst[0]?.row.length ?? 0,
			successes: parts.reduce((sum, part) => sum + part.counts.ok, 0),
			windowMs
		};
		const named = (key: string, text: string) => `${text} (${key})`;
		const stays = worst.find(({ row }) => {
			const last = row.at(-1);
			return last !== undefined && LASTING.includes(last.kind);
		});
		if (stays)
			return verdict(
				'fail',
				named(
					stays.key,
					`${words.failed}${reason(stays.row.slice(-1))}`
				),
				observed
			);
		const [longest] = worst;
		if (longest && longest.row.length >= failAfter)
			return verdict(
				'fail',
				named(
					longest.key,
					`${words.failed} ${times(longest.row.length)} in a row${reason(longest.row)}`
				),
				observed
			);
		const message = (part: (typeof parts)[number]) =>
			named(
				part.key,
				`${words.failed} ${times(part.counts.failed)} ${inWindow}${reason(part.failures)}`
			);
		const broken = parts.find(
			({ counts, share }) =>
				counts.failed + counts.ok >= ATTEMPTS_TO_JUDGE &&
				share >= BROKEN_SHARE
		);
		if (broken) return verdict('fail', message(broken), observed);
		const some = parts.find(({ failures }) => failures.length > 0);
		if (some) return verdict('warn', message(some), observed);
		return verdict(
			'pass',
			parts.length > 0 ? words.working : 'nothing recorded yet',
			observed
		);
	};

	return CHECKS.filter(({ name }) => !excluded.has(name)).map(
		({ description, failed, name, series, working }) => {
			const audience =
				options.describe?.[name]?.audience ?? description.audience;
			return {
				check: () => options.grace(judge(series, { failed, working })),
				describe: {
					...description,
					...(options.group &&
						audience === 'public' && { group: options.group }),
					...options.describe?.[name],
					audience,
					source: SOURCE
				},
				kind: 'readiness',
				name
			};
		}
	);
};
