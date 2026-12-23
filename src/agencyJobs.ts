import { createHash } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import {
	createProtectedJobStore,
	type JobBinding,
	type ProtectedJobOptions
} from './protected';
import type { JobDefinition } from './types';
type Actor = {
	userId: string;
	agentId: string;
	scopes: readonly string[];
	delegationId?: string;
	organizationId?: string;
};
type Action = {
	action: string;
	input: unknown;
	actor: Actor;
	effects: string[];
	resource: { type: string; id: string };
	idempotencyKey: string;
};
type Resolution = {
	operator: string;
	reason: string;
	evidence: string;
	decision: 'confirm' | 'no-effect';
	leaseId: string;
};
type Client = {
	request(
		a: Action
	): Promise<{ action: { actionId: string }; decision: { kind: string } }>;
	issueLease(
		id: string
	): Promise<{ leaseId: string; expiresAt: number; replay?: boolean }>;
	checkLease(
		tenant: string,
		id: string,
		lease: string,
		executor: string
	): Promise<number>;
	execute<T>(v: {
		actionId: string;
		leaseId: string;
		executor: string;
		run: () => Promise<T>;
	}): Promise<{ result: T }>;
	inspectAttempt(
		tenant: string,
		id: string,
		lease: string
	): Promise<{
		action: {
			actionId: string;
			input?: unknown;
			actor: Actor;
			action: string;
			idempotencyKey?: string;
		};
		receipt?: {
			executor: string;
			receiptId: string;
			leaseId: string;
			resultDigest?: string;
			status: string;
			actionId: string;
		};
		pending?: { executor: string; leaseId: string };
		review?: Resolution;
		unused: boolean;
	}>;
	review(id: string, v: Resolution & { result?: unknown }): Promise<unknown>;
};
export type JobReceiverEvidence = { operation: string } & (
	| { status: 'confirmed'; evidence: string }
	| { status: 'unknown' | 'no-effect' }
);
type Config<D extends JobDefinition> = Omit<
	ProtectedJobOptions<D>,
	'grant' | 'lookup' | 'authority'
> & {
	agency: Client;
	actor: Actor;
	effects: readonly string[];
	executor: string;
	durable: true;
	configuration: string;
	lookup: (
		operation: string,
		binding: JobBinding
	) => Promise<JobReceiverEvidence>;
};
function check(x: unknown): asserts x {
	if (!x) throw Error('Invalid Agency job authority or receipt');
}
const hash = (v: unknown) =>
	createHash('sha256').update(JSON.stringify(v)).digest('hex');
const text = (v: unknown) =>
	typeof v === 'string' && v.trim() && v.length <= 512 && !v.includes('\0');
export function jobReceiverOperation(b: JobBinding) {
	check(text(b.token) && text(b.grantId));
	return hash([
		'queue-receiver-v1',
		b.tenant,
		b.id,
		b.fingerprint,
		b.token,
		b.grantId
	]);
}
export function jobAuthority({
	tenant,
	configuration,
	executor,
	actor,
	effects
}: Pick<
	Config<JobDefinition>,
	'tenant' | 'configuration' | 'executor' | 'actor' | 'effects'
>) {
	return hash([
		tenant,
		configuration,
		executor,
		actor.userId,
		actor.agentId,
		actor.organizationId,
		actor.delegationId,
		actor.scopes,
		effects
	]);
}
export function createAgencyJobStore<const D extends JobDefinition>(
	o: Config<D>
) {
	const {
		tenant,
		agency,
		executor,
		configuration,
		lookup,
		authorize,
		verifyReview
	} = o;
	const actor = structuredClone(o.actor),
		effects = [...o.effects];
	check(
		o.durable === true &&
			Array.isArray(actor.scopes) &&
			Array.isArray(o.effects) &&
			[actor.organizationId, actor.delegationId].every(
				(x) => x === undefined || text(x)
			) &&
			[
				executor,
				configuration,
				actor.userId,
				actor.agentId,
				...actor.scopes,
				...effects
			].every(text) &&
			effects.length &&
			[
				authorize,
				lookup,
				verifyReview,
				agency.request,
				agency.issueLease,
				agency.execute,
				agency.review,
				agency.checkLease,
				agency.inspectAttempt
			].every((f) => typeof f === 'function')
	);
	const authority = jobAuthority({
		tenant,
		configuration,
		executor,
		actor,
		effects
	});
	const action = (b: JobBinding) => ({
		actor,
		action: 'queue.' + b.kind,
		effects,
		resource: { type: 'queue-job', id: b.id },
		idempotencyKey: 'queue:' + b.id,
		input: { authority, id: b.id, fingerprint: b.fingerprint }
	});
	function ids(b: JobBinding) {
		const [actionId, leaseId, ...rest] = (b.grantId ?? '').split(':');
		check(actionId && leaseId && !rest.length);
		return { actionId, leaseId };
	}
	async function inspect(b: JobBinding) {
		const { actionId, leaseId } = ids(b);
		const state = await agency.inspectAttempt(tenant, actionId, leaseId);
		const expected = action(b);
		check(
			state.action.actionId === actionId &&
				state.action.idempotencyKey === expected.idempotencyKey &&
				state.action.action === expected.action &&
				isDeepStrictEqual(state.action.input, expected.input)
		);
		return state;
	}
	async function provider(b: JobBinding) {
		const operation = jobReceiverOperation(b);
		const v = structuredClone(await lookup(operation, structuredClone(b)));
		check(v.operation === operation);
		if (v.status === 'confirmed') {
			check(text(v.evidence));
			return { evidence: v.evidence, operation };
		}
		if (v.status === 'no-effect') return null;
		return undefined;
	}
	async function matched(b: JobBinding) {
		const { receipt, review, unused } = await inspect(b);
		if (!receipt && !unused && review?.decision !== 'no-effect')
			return { status: 'unknown' as const };
		const result = await provider(b);
		if (!receipt && result === null)
			return { status: 'no-effect' as const };
		if (!receipt || !result) return { status: 'unknown' as const };
		const { actionId, leaseId } = ids(b);
		check(
			receipt.executor === executor &&
				receipt.actionId === actionId &&
				receipt.leaseId === leaseId &&
				receipt.status === 'succeeded' &&
				receipt.resultDigest === hash({ value: result }) &&
				text(receipt.receiptId)
		);
		return { status: 'confirmed' as const, evidence: receipt.receiptId };
	}
	const store = createProtectedJobStore({
		...o,
		authority,
		async grant(b) {
			const {
				action: { actionId },
				decision
			} = await agency.request(action(b));
			check(decision.kind === 'allow');
			const lease = await agency.issueLease(actionId);
			check(!lease.replay);
			return {
				id: actionId + ':' + lease.leaseId,
				expiresAt: lease.expiresAt
			};
		},
		async authorize(b, step) {
			if ((await authorize(structuredClone(b), step)) !== true)
				return false;
			if (step === 'start' || step === 'renew') {
				const { actionId, leaseId } = ids(b);
				await agency.checkLease(tenant, actionId, leaseId, executor);
			}
			return true;
		},
		async verifyReview(r, b) {
			if (
				(await verifyReview(structuredClone(r), structuredClone(b))) !==
				true
			)
				return false;
			if ('legacyId' in r) return r.disposition === 'pending';
			if (!b.grantId) return r.decision === 'no-effect';
			const { actionId, leaseId } = ids(b);
			const decision = {
				operator: r.actor,
				reason: r.reason,
				evidence: r.evidence,
				decision: r.decision,
				leaseId
			};
			const { pending, review } = await inspect(b);
			if (review)
				check(
					Object.entries(decision).every(
						([k, v]) => review[k as keyof Resolution] === v
					)
				);
			if (pending) {
				check(
					pending.executor === executor &&
						pending.leaseId === leaseId &&
						(await authorize(structuredClone(b), 'lookup')) === true
				);
				const result = await provider(b);
				check(r.decision === 'confirm' ? !!result : result === null);
				check((await authorize(structuredClone(b), 'review')) === true);
				await agency.review(
					actionId,
					result ? { ...decision, result } : decision
				);
			}
			return true;
		},
		lookup: async (b) => (b.grantId ? matched(b) : { status: 'no-effect' })
	});
	store.protectedJobs!.dispatch = async (b, signal, invoke) => {
		const { actionId, leaseId } = ids(b);
		await agency.execute({
			actionId,
			leaseId,
			executor,
			run: async () => {
				check((await authorize(structuredClone(b), 'start')) === true);
				await agency.checkLease(tenant, actionId, leaseId, executor);
				const live = await store.inspect(b.id);
				check(
					live.phase === 'started' &&
						live.token === b.token &&
						live.grantId === b.grantId &&
						live.until! > Date.now()
				);
				signal.throwIfAborted();
				await invoke(structuredClone(b));
				check((await authorize(structuredClone(b), 'lookup')) === true);
				const result = await provider(b);
				check(result);
				return result;
			}
		});
	};
	const baseReport = store.recoveryReport;
	return {
		...store,
		async recoveryReport(id: JobBinding['id']) {
			const r = await baseReport(id);
			if (r.state !== 'done')
				return { ...r, authority: 'agency' as const, verified: false };
			const b = await store.inspect(id);
			check((await authorize(structuredClone(b), 'lookup')) === true);
			let verified = false;
			try {
				const v = await matched(b);
				verified = v.status === 'confirmed' && v.evidence === b.receipt;
			} catch {
				/* Missing or conflicting evidence fails closed. */
			}
			return { ...r, authority: 'agency' as const, verified };
		}
	};
}
/** Use a transaction on the authoritative PostgreSQL primary for each callback. */
export const jobReceiverMigration =
	'CREATE TABLE IF NOT EXISTS absolute_queue_receivers (tenant text NOT NULL, operation text NOT NULL, evidence text NOT NULL, applied boolean NOT NULL, PRIMARY KEY(tenant,operation));';
export function createPostgresJobReceiver<
	T extends {
		query: (
			sql: string,
			args: string[]
		) => Promise<readonly { evidence: string }[]>;
	}
>({
	tenant,
	transaction
}: {
	tenant: string;
	transaction: <R>(fn: (tx: T) => Promise<R>) => Promise<R>;
}) {
	check(text(tenant) && typeof transaction === 'function');
	const valid = (op: string) =>
		check(typeof op === 'string' && /^[a-f0-9]{64}$/.test(op));
	async function record(
		op: string,
		ref: string,
		effect?: (tx: T) => Promise<void>
	) {
		valid(op);
		check(text(ref));
		await transaction(async (tx) => {
			const args = [tenant, op, ref, String(!!effect)];
			const inserted = await tx.query(
				'INSERT INTO absolute_queue_receivers(tenant,operation,evidence,applied) VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING RETURNING evidence',
				args
			);
			if (inserted.length === 1) {
				if (effect) await effect(tx);
				return;
			}
			const rows = await tx.query(
				'SELECT evidence FROM absolute_queue_receivers WHERE tenant=$1 AND operation=$2 AND applied=$3',
				[tenant, op, String(!!effect)]
			);
			check(rows.length === 1 && rows[0]!.evidence === ref);
		});
	}
	async function read(op: string, applied = false) {
		valid(op);
		const rows = await transaction((tx) =>
			tx.query(
				'SELECT evidence FROM absolute_queue_receivers WHERE tenant=$1 AND operation=$2 AND applied=$3',
				[tenant, op, String(applied)]
			)
		);
		if (rows.length === 0) return null;
		check(rows.length === 1 && text(rows[0]!.evidence));
		return rows[0]!.evidence;
	}
	return {
		read: (op: string) => read(op),
		remember: (op: string, ref: string) => record(op, ref),
		apply: (op: string, ref: string, effect: (tx: T) => Promise<void>) => {
			check(typeof effect === 'function');
			return record(op, ref, effect);
		},
		async lookup(operation: string): Promise<JobReceiverEvidence> {
			const evidence = await read(operation, true);
			return evidence === null
				? { operation, status: 'unknown' }
				: { operation, status: 'confirmed', evidence };
		}
	};
}
