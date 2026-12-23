import { createHash } from 'node:crypto';
import { toolFingerprint } from '@absolutejs/reliability';
import type {
	Job,
	JobDefinition,
	JobId,
	JobMapFromDefinition,
	JobStore,
	EnqueueInput
} from './types';
import { assertValidPayload, compileJobValidators } from './validation';
import { DEFAULT_MAX_ATTEMPTS } from './constants';

/** Atomic primary storage. Compare the entire prior string, maintain indexes,
 * check the server deadline and spend the tenant grant in the same commit. */
export type JobJournal = {
	durable: boolean;
	read(tenant: string, id: string): Promise<string | null>;
	scan(
		tenant: string,
		kind: string,
		bucket: string,
		through: number,
		limit: number
	): Promise<string[]>;
	commit(
		tenant: string,
		id: string,
		prior: string | null,
		next: string,
		kind: string,
		bucket: string,
		due: number,
		grant?: string,
		validUntil?: number
	): Promise<boolean>;
};
const check: (ok: unknown) => asserts ok = (ok) => {
	if (!ok) throw Error('Invalid, stale or unauthorized protected job');
};
const text = (s: unknown) =>
	typeof s === 'string' &&
	s.trim() === s &&
	!!s &&
	s.length <= 512 &&
	!s.includes('\0');
const time = (s: number) => Number.isSafeInteger(s) && s >= 0;
const hash = (v: string) => createHash('sha256').update(v).digest('hex');
const clone = <T>(x: T) => structuredClone(x);
export type JobBinding = {
	tenant: string;
	id: JobId;
	businessKey: string;
	kind: string;
	fingerprint: string;
	attempt: number;
	token?: string;
	grantId?: string;
};
type Phase = 'pending' | 'claimed' | 'started' | 'review' | 'done' | 'canceled';
type Review = {
	actor: string;
	reason: string;
	evidence: string;
	workersStopped: true;
};
export type JobReview = Review & {
	id: JobId;
	expected: number;
	decision: 'confirm' | 'no-effect';
};
export type JobAdoption = Review & {
	legacyId: string;
	disposition: 'pending' | 'uncertain' | 'confirmed';
};
type Row = JobBinding & {
	revision: number;
	authority?: string;
	phase: Phase;
	created: number;
	due: number;
	requested: number | null;
	maxAttempts: number;
	payload?: unknown;
	until?: number;
	grantExpiry?: number;
	owner?: string;
	receipt?: string;
	history: (Review & {
		decision: string;
		at: number;
		token?: string;
		grantId?: string;
	})[];
};
export type JobInspection = Omit<Row, 'payload'>;
type Permission =
	| 'enqueue'
	| 'claim'
	| 'start'
	| 'renew'
	| 'lookup'
	| 'cancel'
	| 'review'
	| 'inspect'
	| 'adopt'
	| 'reap';
export type ProtectedJobOptions<D extends JobDefinition> = {
	tenant: string;
	jobs: D;
	afterNoEffect?: (
		review: JobReview,
		binding: JobBinding
	) => Promise<'retry' | 'cancel'>;
	authority?: string;
	journal: JobJournal;
	synthetic?: true;
	authorize: (binding: JobBinding, step: Permission) => Promise<boolean>;
	grant: (binding: JobBinding) => Promise<{ id: string; expiresAt: number }>;
	lookup: (
		binding: JobBinding
	) => Promise<
		| { status: 'confirmed'; evidence: string }
		| { status: 'unknown' | 'no-effect' }
	>;
	verifyReview: (
		review: JobReview | JobAdoption,
		binding: JobBinding
	) => Promise<boolean>;
};
export function createSyntheticJobJournal(options: {
	synthetic: true;
}): JobJournal {
	check(options.synthetic === true);
	const rows = new Map<
			string,
			{
				tenant: string;
				kind: string;
				bucket: string;
				due: number;
				body: string;
			}
		>(),
		spent = new Set<string>();
	const key = (t: string, i: string) => JSON.stringify([t, i]);
	return {
		durable: false,
		async read(t, i) {
			return rows.get(key(t, i))?.body ?? null;
		},
		async scan(t, k, b, n, l) {
			return [...rows.values()]
				.filter(
					(r) =>
						r.tenant === t &&
						r.kind === k &&
						r.bucket === b &&
						r.due <= n
				)
				.sort((a, b) => a.due - b.due)
				.slice(0, l)
				.map((r) => r.body);
		},
		async commit(t, i, p, body, kind, bucket, due, grant, end) {
			if (
				(rows.get(key(t, i))?.body ?? null) !== p ||
				(end !== undefined && Date.now() >= end) ||
				(grant && spent.has(key(t, grant)))
			)
				return false;
			if (grant) spent.add(key(t, grant));
			rows.set(key(t, i), { tenant: t, body, kind, bucket, due });
			return true;
		}
	};
}
function binding(r: Row): JobBinding {
	const {
		tenant,
		id,
		businessKey,
		kind,
		fingerprint,
		attempt,
		token,
		grantId
	} = r;
	return {
		tenant,
		id,
		businessKey,
		kind,
		fingerprint,
		attempt,
		token,
		grantId
	};
}
function inspect({ payload, ...rest }: Row): JobInspection {
	return clone(rest);
}
export function operationId(tenant: string, key: string): JobId {
	const h = hash(JSON.stringify(['queue-v1', tenant, key]));
	return `${h.slice(0, 8)}-${h.slice(8, 12)}-8${h.slice(13, 16)}-a${h.slice(17, 20)}-${h.slice(20, 32)}`;
}
function fingerprint(
	r: Pick<
		Row,
		| 'kind'
		| 'tenant'
		| 'businessKey'
		| 'payload'
		| 'authority'
		| 'requested'
		| 'maxAttempts'
	>
) {
	return hash(
		toolFingerprint(r.kind, [
			r.tenant,
			r.businessKey,
			r.payload,
			r.requested,
			r.maxAttempts,
			...(r.authority ? [r.authority] : [])
		])
	);
}
export function createProtectedJobStore<const D extends JobDefinition>(
	options: ProtectedJobOptions<D>
) {
	type Jobs = JobMapFromDefinition<D>;
	const { tenant, journal, authorize, grant, verifyReview, lookup } = options;
	const authority = options.authority;
	check(authority === undefined || text(authority));
	const validators = compileJobValidators(options.jobs);
	check(
		text(tenant) &&
			(journal.durable === true || options.synthetic === true) &&
			[
				authorize,
				grant,
				verifyReview,
				lookup,
				journal.commit,
				journal.read,
				journal.scan
			].every((f) => typeof f === 'function')
	);
	const permit = async (r: Row, step: Permission) => {
		check((await authorize(binding(r), step)) === true);
	};
	const parse = (body: string, id?: JobId) => {
		const r = JSON.parse(body) as Row;
		check(
			r.authority === authority &&
				r.tenant === tenant &&
				text(r.businessKey) &&
				r.id === operationId(tenant, r.businessKey) &&
				(!id || r.id === id) &&
				text(r.kind) &&
				Number.isSafeInteger(r.revision) &&
				r.revision > 0
		);
		if (r.phase !== 'done' && r.phase !== 'canceled')
			check(r.fingerprint === fingerprint(r));
		return { r, body };
	};
	const load = async (id: JobId) => {
		const v = await journal.read(tenant, id);
		check(v);
		return parse(v, id);
	};
	const save = async (
		body: string | null,
		r: Row,
		grantId?: string,
		deadline?: number
	) => {
		const terminal = r.phase === 'done' || r.phase === 'canceled';
		const leased = r.phase === 'claimed' || r.phase === 'started';
		if (terminal) delete r.payload;
		if (!leased) {
			delete r.owner;
			delete r.until;
		}
		r.revision++;
		check(time(r.revision));
		return (
			(await journal.commit(
				tenant,
				r.id,
				body,
				JSON.stringify(r),
				r.kind,
				leased ? 'leased' : r.phase,
				leased ? r.until! : r.due,
				grantId,
				deadline
			)) === true
		);
	};
	const reviewed = async (r: Row, a: JobReview | JobAdoption) => {
		check(
			a.workersStopped === true &&
				[a.actor, a.reason, a.evidence].every(text) &&
				(await verifyReview(clone(a), binding(r))) === true
		);
		r.history.push({
			actor: a.actor,
			reason: a.reason,
			evidence: a.evidence,
			workersStopped: true,
			decision:
				'legacyId' in a
					? 'adopt:' + a.disposition + ':' + a.legacyId
					: a.decision,
			at: Date.now(),
			token: r.token,
			grantId: r.grantId
		});
	};
	const enqueue = async <K extends keyof Jobs>(
		raw: EnqueueInput<Jobs, K>,
		legacy?: JobAdoption
	) => {
		const {
			kind,
			payload,
			runAt,
			idempotencyKey,
			maxAttempts = DEFAULT_MAX_ATTEMPTS
		} = clone(raw);
		check(
			typeof kind === 'string' &&
				text(kind) &&
				validators.has(kind) &&
				typeof idempotencyKey === 'string' &&
				text(idempotencyKey) &&
				time(maxAttempts) &&
				maxAttempts > 0 &&
				(runAt === undefined || time(runAt))
		);
		assertValidPayload(validators.get(kind), kind, payload);
		const now = Date.now(),
			id = operationId(tenant, idempotencyKey);
		const r: Row = {
			id,
			tenant,
			kind,
			businessKey: idempotencyKey,
			maxAttempts,
			requested: runAt ?? null,
			created: now,
			due: runAt ?? now,
			phase: 'pending',
			attempt: 0,
			revision: 0,
			authority,
			history: [],
			payload,
			fingerprint: ''
		};
		r.fingerprint = fingerprint(r);
		await permit(r, legacy ? 'adopt' : 'enqueue');
		if (legacy) {
			const a = clone(legacy);
			check(
				text(a.legacyId) &&
					['pending', 'uncertain', 'confirmed'].includes(
						a.disposition
					)
			);
			await reviewed(r, a);
			if (a.disposition === 'uncertain') {
				r.phase = 'review';
				r.token = 'legacy:' + a.legacyId;
				r.attempt = 1;
			}
			if (a.disposition === 'confirmed') {
				r.phase = 'done';
				r.receipt = a.evidence;
			}
		}
		if (!(await save(null, r))) {
			const prior = (await load(id)).r;
			check(
				!legacy &&
					prior.fingerprint === r.fingerprint &&
					prior.businessKey === r.businessKey
			);
		}
		return id;
	};
	const owned = async (
		id: JobId,
		token: string,
		phase: 'claimed' | 'started'
	) => {
		const v = await load(id);
		check(
			text(token) &&
				v.r.token === token &&
				v.r.phase === phase &&
				v.r.until! > Date.now()
		);
		return v;
	};
	const hold = async (id: JobId, token: string) => {
		for (let n = 0; n < 3; n++) {
			const { body, r } = await load(id);
			if (r.token !== token || r.phase !== 'started') return;
			r.phase = 'review';
			if (await save(body, r)) return;
		}
		throw Error('Protected job requires recovery');
	};
	const start = async (id: JobId, token: string, lease: number) => {
		const { body, r } = await owned(id, token, 'claimed');
		const deadline = r.until!;
		const g = clone(await grant(binding(r)));
		check(text(g.id) && time(g.expiresAt));
		r.grantId = g.id;
		r.grantExpiry = g.expiresAt;
		await permit(r, 'start');
		r.phase = 'started';
		r.until = Math.min(Date.now() + lease, g.expiresAt);
		check(
			r.until > Date.now() &&
				(await save(body, r, g.id, Math.min(deadline, g.expiresAt)))
		);
		return { scope: binding(r), until: r.until };
	};
	const renew = async (id: JobId, token: string, lease: number) => {
		const { body, r } = await owned(id, token, 'started');
		const deadline = r.until!;
		await permit(r, 'renew');
		r.until = Math.min(Date.now() + lease, r.grantExpiry!);
		check(await save(body, r, undefined, deadline));
		return r.until;
	};
	const confirm = async (id: JobId, token: string) => {
		const { body, r } = await owned(id, token, 'started');
		await permit(r, 'lookup');
		const result = await lookup(binding(r));
		check(result.status === 'confirmed' && text(result.evidence));
		r.phase = 'done';
		r.receipt = result.evidence;
		check(await save(body, r, undefined, r.until));
	};
	const scan = async (
		kind: string,
		bucket: string,
		through: number,
		limit: number
	) =>
		(await journal.scan(tenant, kind, bucket, through, limit)).map(
			(body) => {
				const v = parse(body);
				check(v.r.kind === kind);
				return v;
			}
		);
	const store: JobStore<Jobs> = {
		protectedJobs: {
			start,
			renew,
			hold,
			confirm,
			durable: journal.durable
		},
		supportsKindFiltering: true,
		enqueue: (input) => enqueue(input),
		async claimDue({ kinds, limit, now, workerId, leaseMs }) {
			check(
				leaseMs !== undefined &&
					time(leaseMs) &&
					leaseMs > 0 &&
					text(workerId) &&
					time(now) &&
					time(limit) &&
					limit <= 1000
			);
			const result: Job<Jobs>[] = [];
			for (const kind of kinds ?? validators.keys()) {
				if (!validators.has(kind) || result.length === limit) continue;
				for (const { r, body } of await scan(
					kind,
					'pending',
					Math.min(now, Date.now()),
					limit - result.length
				)) {
					check(r.phase === 'pending' && r.due <= Date.now());
					r.owner = workerId;
					r.token = crypto.randomUUID();
					r.attempt++;
					r.phase = 'claimed';
					r.until = Date.now() + leaseMs;
					await permit(r, 'claim');
					if (await save(body, r))
						result.push({
							id: r.id,
							kind,
							attempts: r.attempt - 1,
							createdAt: r.created,
							updatedAt: Date.now(),
							status: 'claimed',
							maxAttempts: r.maxAttempts,
							runAt: r.due,
							lockedAt: Date.now(),
							lockedBy: workerId,
							claimToken: r.token,
							idempotencyKey: r.businessKey,
							payload: r.payload as Jobs[keyof Jobs]
						});
				}
			}
			return result;
		},
		async reapStuck({ now }) {
			let count = 0;
			for (const kind of validators.keys())
				for (const { body, r } of await scan(
					kind,
					'leased',
					Math.min(now, Date.now()),
					100
				)) {
					check(
						r.until! <= Date.now() &&
							(r.phase === 'started' || r.phase === 'claimed')
					);
					await permit(r, 'reap');
					if (r.phase === 'started' || r.attempt >= r.maxAttempts)
						r.phase = 'review';
					else {
						r.phase = 'pending';
						delete r.token;
					}
					if (await save(body, r)) count++;
				}
			return count;
		},
		async complete() {
			throw Error('Verified receipt required');
		},
		async fail() {
			throw Error('Review required');
		},
		async completeClaim() {
			return false;
		},
		async failClaim(id, token) {
			const { r, body } = await owned(id, token, 'claimed');
			r.phase = 'review';
			return save(body, r, undefined, r.until);
		},
		async cancel(id) {
			const { r, body } = await load(id);
			await permit(r, 'cancel');
			if (['review', 'done', 'canceled'].includes(r.phase)) return false;
			r.phase = r.phase === 'started' ? 'review' : 'canceled';
			return save(body, r);
		}
	};
	return Object.assign(store, {
		async recoveryReport(id: JobId) {
			const { r } = await load(id);
			await permit(r, 'inspect');
			return {
				kind: 'job-recovery' as const,
				package: '@absolutejs/queue' as const,
				contract: 1 as const,
				observedAt: Date.now(),
				protected: true,
				state: r.phase,
				attempts: r.attempt,
				receipt: !!r.receipt,
				expired: r.until !== undefined && r.until <= Date.now(),
				durable: journal.durable
			};
		},
		async reconcile(id: JobId) {
			const { r, body } = await load(id);
			check(r.phase === 'review');
			await permit(r, 'lookup');
			const result = await lookup(binding(r));
			if (result.status !== 'confirmed') return false;
			check(text(result.evidence));
			await permit(r, 'lookup');
			r.phase = 'done';
			r.receipt = result.evidence;
			return save(body, r);
		},
		adopt: <K extends keyof Jobs>(
			input: EnqueueInput<Jobs, K>,
			review: JobAdoption
		) => enqueue(input, clone(review)),
		async inspect(id: JobId) {
			const { r } = await load(id);
			await permit(r, 'inspect');
			return inspect(r);
		},
		async listReviews(kind: string, limit = 50) {
			check(time(limit) && limit > 0 && limit <= 1000);
			const rows = await scan(
				kind,
				'review',
				Number.MAX_SAFE_INTEGER,
				limit
			);
			for (const { r } of rows) await permit(r, 'inspect');
			return rows.map(({ r }) => inspect(r));
		},
		async review(raw: JobReview) {
			const a = clone(raw),
				{ r, body } = await load(a.id);
			check(
				r.phase === 'review' &&
					r.revision === a.expected &&
					['confirm', 'no-effect'].includes(a.decision)
			);
			await permit(r, 'review');
			await reviewed(r, a);
			await permit(r, 'lookup');
			const result = await lookup(binding(r));
			if (a.decision === 'confirm') {
				check(result.status === 'confirmed' && text(result.evidence));
				r.phase = 'done';
				r.receipt = result.evidence;
			} else {
				check(result.status === 'no-effect');
				const next = options.afterNoEffect
					? await options.afterNoEffect(clone(a), binding(r))
					: 'retry';
				check(next === 'cancel' || next === 'retry');
				r.phase = next === 'retry' ? 'pending' : 'canceled';
				delete r.token;
				delete r.grantId;
				delete r.grantExpiry;
			}
			await permit(r, 'review');
			check(await save(body, r));
			return inspect(r);
		}
	});
}
