import { parseCronExpression, cronMatchesMinute } from './cron';

export type ScheduleIdentity = { tenant: string; id: string };
export type ManagedSchedule = {
	configuration: string;
	enabled: boolean;
	ttlMs: number;
	catchUp?: 'latest' | 'skip';
} & ({ every: number; cron?: never } | { cron: string; every?: never });
export type ScheduleOccurrence = ScheduleIdentity & {
	configuration: string;
	generation: number;
	due: number;
	expires: number;
	key: string;
	input: string;
};
export type ScheduledDispatch = ScheduleOccurrence & {
	signal: AbortSignal;
	authorize: () => Promise<void>;
};
export type ScheduleTask = {
	/** Side-effect-free. Return a non-secret binding, such as a checkpoint revision. */
	prepare: (slot: Omit<ScheduleOccurrence, 'input'>) => Promise<string>;
	execute: (dispatch: ScheduledDispatch) => Promise<void>;
	lookup: (
		occurrence: ScheduleOccurrence
	) => Promise<'complete' | 'no-effect' | 'unknown'>;
	durableIdempotency?: true;
};
type Pending = {
	idempotent: boolean;
	occurrence: ScheduleOccurrence;
	phase: 'ready' | 'started' | 'held';
	token: string;
	cancelled: boolean;
};
export type ScheduleState = ScheduleIdentity & {
	revision: number;
	generation: number;
	definition: ManagedSchedule;
	through: number;
	pending?: Pending;
	lastCompleted?: string;
};
export type ScheduleAudit = {
	action: string;
	actor: string;
	evidence: string;
	key?: string;
};
export type ScheduleStore = {
	durable: boolean;
	read: (identity: ScheduleIdentity) => Promise<ScheduleState | null>;
	commit: (
		expected: number,
		next: ScheduleState,
		audit: ScheduleAudit
	) => Promise<boolean>;
};
type Review = { actor: string; evidence: string; expected: number };
type Change = Review &
	(
		| {
				action: 'configure';
				definition: ManagedSchedule;
				baseline?: number;
				workersStopped?: true;
		  }
		| { action: 'cancel'; key: string }
		| { action: 'confirm' | 'no-effect'; key: string; workersStopped: true }
	);
export type ManagedSchedulerOptions = ScheduleIdentity & {
	store: ScheduleStore;
	synthetic?: true;
	configuration: string;
	task: ScheduleTask;
	authorize: (
		identity: ScheduleIdentity,
		step: string,
		occurrence?: ScheduleOccurrence
	) => Promise<boolean>;
	verifyReview: (
		change: Change,
		state: ScheduleState | null,
		identity: ScheduleIdentity
	) => Promise<boolean>;
	now?: () => number;
};
function ensure(value: unknown): asserts value {
	if (!value) throw Error('Invalid, stale or unauthorized schedule');
}
const text = (s: unknown) =>
	typeof s === 'string' &&
	s.trim() === s &&
	!!s &&
	s.length <= 512 &&
	!s.includes('\0');
const time = (t: number) =>
	Number.isSafeInteger(t) && t >= 0 && t <= 8640000000000000;
const copy = <T>(x: T): T => structuredClone(x);
const identityKey = (s: ScheduleIdentity) => JSON.stringify([s.tenant, s.id]);
function valid(d: ManagedSchedule) {
	ensure(
		text(d.configuration) &&
			typeof d.enabled === 'boolean' &&
			time(d.ttlMs) &&
			d.ttlMs > 0 &&
			[undefined, 'latest', 'skip'].includes(d.catchUp)
	);
	if (d.every !== undefined)
		ensure(time(d.every) && d.every > 0 && d.cron === undefined);
	else {
		ensure(text(d.cron) && d.ttlMs <= 604800000);
		parseCronExpression(d.cron!);
	}
}
function latest(d: ManagedSchedule, through: number, now: number) {
	if (d.every !== undefined) {
		const count = Math.floor((now - through) / d.every);
		if (count <= 0) return;
		const due = through + count * d.every;
		return {
			due,
			skip: due + d.ttlMs <= now || (d.catchUp === 'skip' && count > 1)
		};
	}
	const pattern = parseCronExpression(d.cron);
	const minute = Math.floor(now / 60000) * 60000;
	for (let at = minute; at > through && at > now - d.ttlMs; at -= 60000) {
		if (cronMatchesMinute(pattern, at))
			return { due: at, skip: d.catchUp === 'skip' && at !== minute };
	}
	if (now - through >= d.ttlMs) return { due: now - d.ttlMs, skip: true };
}
export function createSyntheticScheduleStore(options: {
	synthetic: true;
}): ScheduleStore {
	ensure(options.synthetic === true);
	const rows = new Map<string, ScheduleState>();
	return {
		durable: false,
		read: async (s) => copy(rows.get(identityKey(s)) ?? null),
		commit: async (expected, next) => {
			const key = identityKey(next);
			if ((rows.get(key)?.revision ?? 0) !== expected) return false;
			rows.set(key, copy(next));
			return true;
		}
	};
}
export const scheduleMigration = `
CREATE TABLE IF NOT EXISTS absolute_queue_schedules(
 tenant text NOT NULL, name text NOT NULL, revision bigint NOT NULL CHECK(revision>0), state jsonb NOT NULL, PRIMARY KEY(tenant,name));
CREATE TABLE IF NOT EXISTS absolute_queue_schedule_audit(
 tenant text NOT NULL, name text NOT NULL, revision bigint NOT NULL, decision jsonb NOT NULL,
 recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),PRIMARY KEY(tenant,name,revision));`;
export function createPostgresScheduleStore(options: {
	query: (
		sql: string,
		args: string[]
	) => Promise<readonly Record<string, unknown>[]>;
}): ScheduleStore {
	const { query } = options;
	return {
		durable: true,
		read: async ({ tenant, id }) => {
			const rows = await query(
				'SELECT revision,state FROM absolute_queue_schedules WHERE tenant=$1 AND name=$2',
				[tenant, id]
			);
			if (!rows.length) return null;
			const row = rows[0];
			const state = row?.state as ScheduleState;
			ensure(
				rows.length === 1 &&
					state?.tenant === tenant &&
					state.id === id &&
					state.revision === Number(row?.revision)
			);
			return state;
		},
		commit: async (expected, next, audit) => {
			ensure(time(expected) && next.revision === expected + 1);
			const mutation =
				expected === 0
					? 'INSERT INTO absolute_queue_schedules(tenant,name,revision,state) VALUES ($1,$2,$3::bigint+1,$4::text::jsonb) ON CONFLICT DO NOTHING'
					: 'UPDATE absolute_queue_schedules SET state=$4::text::jsonb, revision=revision+1 WHERE tenant=$1 AND name=$2 AND revision=$3::bigint';
			const rows = await query(
				'WITH won AS (' +
					mutation +
					' RETURNING tenant,name,revision) INSERT INTO absolute_queue_schedule_audit(tenant,name,revision,decision) SELECT tenant,name,revision,$5::text::jsonb FROM won RETURNING revision',
				[
					next.tenant,
					next.id,
					String(expected),
					JSON.stringify(next),
					JSON.stringify(audit)
				]
			);
			return (
				rows.length === 1 && Number(rows[0]?.revision) === next.revision
			);
		}
	};
}
export function createManagedScheduler(options: ManagedSchedulerOptions) {
	const {
		tenant,
		id,
		store,
		configuration,
		authorize,
		verifyReview,
		now = Date.now
	} = options;
	const task = Object.freeze({ ...options.task });
	const identity = Object.freeze({ tenant, id });
	ensure(
		text(tenant) &&
			text(id) &&
			text(configuration) &&
			(store.durable === true || options.synthetic === true)
	);
	ensure(
		[
			authorize,
			verifyReview,
			task.prepare,
			task.execute,
			task.lookup
		].every((f) => typeof f === 'function')
	);
	const clock = () => {
		const t = now();
		ensure(time(t));
		return t;
	};
	const permit = async (step: string, o?: ScheduleOccurrence) =>
		ensure((await authorize(identity, step, copy(o))) === true);
	const read = async () => {
		await permit('inspect');
		const state = await store.read(identity);
		if (state) {
			ensure(
				state.id === id &&
					state.tenant === tenant &&
					time(state.revision) &&
					state.revision > 0 &&
					time(state.generation) &&
					state.generation > 0 &&
					time(state.through)
			);
			valid(state.definition);
			const p = state.pending;
			if (p) {
				const o = p.occurrence;
				ensure(
					['ready', 'started', 'held'].includes(p.phase) &&
						text(p.token) &&
						typeof p.cancelled === 'boolean' &&
						identityKey(o) === identityKey(identity) &&
						text(o.input) &&
						text(o.key) &&
						text(o.configuration) &&
						time(o.due) &&
						time(o.expires) &&
						o.expires > o.due &&
						time(o.generation)
				);
			}
		}
		return copy(state);
	};
	const save = async (
		row: ScheduleState,
		action: string,
		key?: string,
		review?: Review
	) => {
		const next = { ...row, revision: row.revision + 1 };
		ensure(time(next.revision));
		await permit(action, row.pending?.occurrence);
		ensure(
			(await store.commit(row.revision, copy(next), {
				actor: review?.actor ?? 'scheduler',
				evidence: review?.evidence ?? action,
				action,
				key
			})) === true
		);
		return next;
	};
	let active: AbortController | undefined;
	const review = async (input: Change) => {
		const change = copy(input);
		const row = await read();
		ensure(
			text(change.actor) &&
				text(change.evidence) &&
				change.expected === (row?.revision ?? 0)
		);
		ensure(
			(await verifyReview(copy(change), copy(row), identity)) === true
		);
		if (change.action === 'configure') {
			valid(change.definition);
			ensure(change.definition.configuration === configuration);
			const anchor = change.baseline ?? clock();
			ensure(
				time(anchor) &&
					anchor <= clock() &&
					(!row || change.baseline === undefined) &&
					(change.baseline === undefined ||
						change.workersStopped === true)
			);
			const pending = row?.pending;
			const next = await save(
				{
					...identity,
					definition: change.definition,
					revision: change.expected,
					generation: (row?.generation ?? 0) + 1,
					through: Math.max(anchor, row?.through ?? 0),
					lastCompleted: row?.lastCompleted,
					pending:
						pending && pending.phase !== 'ready'
							? { ...pending, cancelled: true }
							: undefined
				},
				'configure',
				pending?.occurrence.key,
				change
			);
			active?.abort();
			return next;
		}
		ensure(row?.pending && row.pending.occurrence.key === change.key);
		const pending = row.pending;
		if (change.action === 'cancel') {
			const next = await save(
				{
					...row,
					pending:
						pending.phase === 'ready'
							? undefined
							: { ...pending, cancelled: true }
				},
				'cancel',
				change.key,
				change
			);
			active?.abort();
			return next;
		}
		ensure(
			(change.action === 'confirm' || change.action === 'no-effect') &&
				change.workersStopped === true &&
				pending.phase !== 'ready' &&
				!active
		);
		return save(
			{
				...row,
				pending: undefined,
				lastCompleted:
					change.action === 'confirm' ? change.key : row.lastCompleted
			},
			change.action,
			change.key,
			change
		);
	};
	const eligible = (row: ScheduleState, p: Pending) =>
		row.definition.enabled &&
		!p.cancelled &&
		row.generation === p.occurrence.generation &&
		row.definition.configuration === configuration &&
		p.occurrence.configuration === configuration &&
		clock() >= p.occurrence.due &&
		clock() < p.occurrence.expires;
	const tick = async (signal?: AbortSignal) => {
		signal?.throwIfAborted();
		let row = await read();
		ensure(row);
		if (
			row.pending?.phase === 'ready' &&
			row.definition.configuration === configuration
		) {
			const newer = latest(row.definition, row.through, clock());
			if (newer)
				row = await save(
					{ ...row, pending: undefined },
					'superseded',
					row.pending.occurrence.key
				);
		}
		if (!row.pending) {
			if (
				!row.definition.enabled ||
				row.definition.configuration !== configuration
			)
				return 'idle';
			const slot = latest(row.definition, row.through, clock());
			if (!slot) return 'idle';
			if (slot.skip) {
				await save({ ...row, through: slot.due }, 'skip');
				return 'skipped';
			}
			const occurrence = {
				tenant,
				id,
				configuration,
				generation: row.generation,
				due: slot.due,
				expires: slot.due + row.definition.ttlMs,
				key: crypto.randomUUID()
			};
			ensure(time(occurrence.expires));
			await permit('prepare', { ...occurrence, input: '' });
			signal?.throwIfAborted();
			const input = await task.prepare(copy(occurrence));
			ensure(text(input));
			signal?.throwIfAborted();
			row = await save(
				{
					...row,
					through: slot.due,
					pending: {
						occurrence: { ...occurrence, input },
						phase: 'ready',
						idempotent: task.durableIdempotency === true,
						cancelled: false,
						token: crypto.randomUUID()
					}
				},
				'claim',
				occurrence.key
			);
		}
		const pending = row.pending!;
		const o = pending.occurrence;
		if (pending.phase !== 'ready') {
			if (o.configuration !== configuration) return 'review';
			await permit('lookup', o);
			const result = await task.lookup(copy(o));
			if (result === 'complete') {
				await save(
					{ ...row, pending: undefined, lastCompleted: o.key },
					'verified',
					o.key
				);
				return 'completed';
			}
			if (
				pending.phase !== 'held' ||
				!eligible(row, pending) ||
				(result !== 'no-effect' &&
					!(
						result === 'unknown' &&
						pending.idempotent === true &&
						task.durableIdempotency === true
					))
			)
				return 'review';
		} else if (!eligible(row, pending)) {
			if (clock() >= o.expires) {
				await save({ ...row, pending: undefined }, 'expired', o.key);
				return 'skipped';
			}
			return 'idle';
		}
		signal?.throwIfAborted();
		const token = crypto.randomUUID();
		const started = await save(
			{ ...row, pending: { ...pending, phase: 'started', token } },
			'dispatch',
			o.key
		);
		const controller = new AbortController();
		active = controller;
		const stop = () => controller.abort();
		signal?.addEventListener('abort', stop, { once: true });
		if (signal?.aborted) stop();
		const guard = async () => {
			try {
				controller.signal.throwIfAborted();
				await permit('execute', o);
				const live = await read();
				ensure(
					live?.pending?.token === token &&
						live.pending.phase === 'started'
				);
				ensure(eligible(live, live.pending));
				controller.signal.throwIfAborted();
			} catch {
				stop();
				throw Error('Schedule no longer authorized');
			}
		};
		const monitor = setInterval(() => {
			if (!checking) {
				checking = true;
				void guard()
					.catch(stop)
					.finally(() => {
						checking = false;
					});
			}
		}, 1000);
		let checking = false;
		try {
			await guard();
			await task.execute({
				...copy(o),
				authorize: guard,
				signal: controller.signal
			});
			await guard();
			await save(
				{ ...started, pending: undefined, lastCompleted: o.key },
				'complete',
				o.key
			);
			return 'completed';
		} catch {
			const live = await read();
			if (
				live?.pending?.token === token &&
				live.pending.phase === 'started'
			) {
				await save(
					{
						...live,
						pending: {
							...live.pending,
							phase: 'held',
							cancelled:
								live.pending.cancelled ||
								controller.signal.aborted
						}
					},
					'hold',
					o.key
				);
			}
			return live?.lastCompleted === o.key ? 'completed' : 'review';
		} finally {
			clearInterval(monitor);
			signal?.removeEventListener('abort', stop);
			stop();
			active = undefined;
		}
	};
	let busy = false;
	return Object.freeze({
		read,
		review,
		tick: async (signal?: AbortSignal) => {
			if (busy) return 'busy' as const;
			busy = true;
			try {
				return await tick(signal);
			} finally {
				busy = false;
			}
		}
	});
}
