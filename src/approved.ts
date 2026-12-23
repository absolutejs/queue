import { createHash } from 'node:crypto';
import { toolFingerprint } from '@absolutejs/reliability';
import { Type } from 'typebox';
import {
	createAgencyJobStore,
	jobReceiverOperation,
	jobAuthority,
	type JobReceiverEvidence
} from './agencyJobs';
import { operationId, type JobBinding, type JobReview } from './protected';
import type { ApprovedRequestStorage } from './requestStorage';
import { createQueueWorker } from './worker';
import { createJobRegistry } from './registry';
import type { CreateQueueWorkerOptions, JobMapFromDefinition } from './types';

type Approval = { id: string; expiresAt: number };
type Audit = {
	expected: number;
	actor: string;
	reason: string;
	evidence: string;
};
type Stage =
	| 'approve'
	| 'prepare'
	| 'dispatch'
	| 'reconcile'
	| 'revoke'
	| 'rotate'
	| 'close'
	| 'inspect';
type Handle = { reference: string; digest: string };
type RecordBody = Handle & {
	authority: string;
	revision: number;
	approval: Approval;
	sealed: string | null;
	revoked: boolean;
	operation?: string;
	sent: boolean;
	changes: (Audit & {
		at: number;
		action: string;
		approval: Approval;
		operation?: string;
		sent: boolean;
	})[];
};
type Base = Parameters<typeof createAgencyJobStore>[0];
type Options<T> = Omit<
	Base,
	'lookup' | 'jobs' | 'afterNoEffect' | 'synthetic'
> & {
	storage: ApprovedRequestStorage;
	codec: {
		seal(context: string, value: unknown): Promise<string>;
		open(context: string, value: string): Promise<unknown>;
	};
	permit: (
		input: Handle & {
			tenant: string;
			authority: string;
			stage: Stage;
			approval: Approval;
			revision: number;
			operation?: string;
			audit?: Audit;
			request?: T;
		}
	) => Promise<boolean>;
	receiver: (
		request: (
			operation: string,
			purpose: 'prepare' | 'dispatch' | 'reconcile'
		) => Promise<T>
	) => {
		submit(operation: string, signal: AbortSignal): Promise<void>;
		lookup(operation: string): Promise<JobReceiverEvidence>;
	};
};
function check(x: unknown): asserts x {
	if (!x) throw Error('Invalid, changed or unauthorized approved request');
}
const text = (x: unknown) =>
	typeof x === 'string' && x.trim() && x.length <= 512 && !x.includes('\0');
const hash = (value: string) =>
	createHash('sha256').update(value).digest('hex');
const clone = structuredClone;
const proof = (a: Audit) => ({
	actor: a.actor,
	reason: a.reason,
	evidence: a.evidence,
	expected: a.expected
});
const checkedApproval = (a: Approval) => {
	check(
		text(a.id) &&
			Number.isSafeInteger(a.expiresAt) &&
			a.expiresAt > Date.now()
	);
	return { id: a.id, expiresAt: a.expiresAt };
};
/** Managed requests only. No public handler or unguarded provider submission. */
export function createApprovedJobQueue<T>(options: Options<T>) {
	const o = {
		...options,
		actor: clone(options.actor),
		effects: [...options.effects]
	};
	const { tenant, storage, codec, permit, receiver, authorize, agency } = o;
	check(
		storage.durable === true &&
			o.journal.durable === true &&
			[
				storage.read,
				storage.commit,
				permit,
				receiver,
				codec.seal,
				codec.open
			].every((f) => typeof f === 'function')
	);
	const authority = jobAuthority(o);
	const kind = 'approved.' + authority;
	const jobs = {
		[kind]: Type.Object(
			{ reference: Type.String(), digest: Type.String() },
			{ additionalProperties: false }
		)
	};
	const ref = (key: string) => {
		check(text(key));
		return hash(JSON.stringify(['approved.v1', tenant, key]));
	};
	const context = (r: Handle) =>
		JSON.stringify([
			'approved.v1',
			tenant,
			authority,
			r.reference,
			r.digest
		]);
	const digest = (reference: string, request: T) =>
		hash(
			toolFingerprint('approved.v1', [
				tenant,
				authority,
				reference,
				request
			])
		);
	function parse(reference: string, s: string): RecordBody {
		const r = JSON.parse(s) as RecordBody;
		check(
			r.authority === authority &&
				r.reference === reference &&
				Number.isSafeInteger(r.revision) &&
				r.revision > 0 &&
				Array.isArray(r.changes)
		);
		return r;
	}
	async function load(reference: string) {
		const before = await storage.read(tenant, reference);
		check(before);
		return { before, r: parse(reference, before) };
	}
	async function allow(
		r: RecordBody,
		stage: Stage,
		audit?: Audit,
		request?: T
	) {
		if (audit)
			check(
				[audit.actor, audit.reason, audit.evidence].every(text) &&
					audit.expected === r.revision
			);
		check(
			(await permit(
				clone({
					stage,
					tenant,
					authority,
					reference: r.reference,
					digest: r.digest,
					approval: r.approval,
					operation: r.operation,
					revision: r.revision,
					audit,
					request
				})
			)) === true
		);
	}
	function live(r: RecordBody) {
		check(!r.revoked && r.sealed && r.approval.expiresAt > Date.now());
	}
	async function decode(r: RecordBody) {
		check(r.sealed);
		try {
			const value = clone(await codec.open(context(r), r.sealed)) as T;
			check(digest(r.reference, value) === r.digest);
			return value;
		} catch {
			throw Error('Protected request unavailable');
		}
	}
	async function seal(r: RecordBody, value: T) {
		try {
			r.sealed = await codec.seal(context(r), clone(value));
			check(
				typeof r.sealed === 'string' &&
					r.sealed.trim() &&
					Buffer.byteLength(r.sealed) <= 8388608
			);
			await decode(r);
		} catch {
			throw Error('Protected request storage failed');
		}
	}
	async function save(
		before: string | null,
		r: RecordBody,
		active = false,
		reserve = false,
		deadline?: number
	) {
		if (active) live(r);
		r.revision++;
		return (
			(await storage.commit({
				tenant,
				reference: r.reference,
				before,
				after: JSON.stringify(r),
				approvalId: reserve ? r.approval.id : undefined,
				deadline: active
					? Math.min(r.approval.expiresAt, deadline ?? Infinity)
					: undefined
			})) === true
		);
	}
	function log(r: RecordBody, action: string, a: Audit) {
		r.changes.push({
			...proof(a),
			action,
			at: Date.now(),
			approval: r.approval,
			operation: r.operation,
			sent: r.sent
		});
	}
	function bound(b: JobBinding) {
		check(
			b.tenant === tenant &&
				b.kind === kind &&
				operationId(tenant, b.businessKey) === b.id
		);
		return jobReceiverOperation(b);
	}
	async function dispatchable(b: JobBinding) {
		const [action, lease] = b.grantId!.split(':');
		check((await authorize(clone(b), 'start')) === true);
		const until = await agency.checkLease(
			tenant,
			action!,
			lease!,
			o.executor
		);
		const current = await store.inspect(b.id);
		check(
			current.phase === 'started' &&
				current.token === b.token &&
				current.grantId === b.grantId &&
				current.fingerprint === b.fingerprint
		);
		return Math.min(until, current.until!);
	}
	function access(b: JobBinding, writing: boolean, signal?: AbortSignal) {
		return async (
			operation: string,
			purpose: 'prepare' | 'dispatch' | 'reconcile'
		) => {
			check(
				operation === bound(b) &&
					(writing
						? purpose === 'prepare' || purpose === 'dispatch'
						: purpose === 'reconcile')
			);
			const { before, r } = await load(b.businessKey);
			check(r.operation === operation && r.sealed);
			if (writing) {
				live(r);
				check(!r.sent);
			}
			await allow(r, purpose);
			const value = await decode(r);
			await allow(r, purpose);
			if (writing) {
				const end = await dispatchable(b);
				signal!.throwIfAborted();
				if (purpose === 'dispatch') {
					r.sent = true;
					check(await save(before, r, true, false, end));
				} else
					check((await storage.read(tenant, r.reference)) === before);
				live(r);
				check(end > Date.now());
				signal!.throwIfAborted();
			} else check((await storage.read(tenant, r.reference)) === before);
			return value;
		};
	}
	const store = createAgencyJobStore({
		...o,
		jobs,
		async authorize(b, step) {
			if ((await authorize(clone(b), step)) !== true) return false;
			if (['start', 'renew', 'claim', 'enqueue'].includes(step)) {
				const { r } = await load(b.businessKey);
				if (
					step === 'claim' &&
					(!r.sealed ||
						r.revoked ||
						r.approval.expiresAt <= Date.now())
				) {
					await store.cancel!(b.id);
					return true; // stale claim CAS cannot succeed
				}
				live(r);
				if (r.operation && step !== 'enqueue')
					check(r.operation === bound(b));
			}
			return true;
		},
		async lookup(op, b) {
			check(op === bound(b));
			const { r } = await load(b.businessKey);
			if (!r.operation || !r.sent)
				return { operation: op, status: 'no-effect' as const };
			check(r.operation === op && r.sealed);
			await allow(r, 'reconcile');
			return receiver(access(b, false)).lookup(op);
		},
		async afterNoEffect(a, b) {
			const replacement = (a as JobReview & { replacement?: Approval })
				.replacement;
			const { r, before } = await load(b.businessKey);
			const prior = r.changes.find(
				(e) =>
					['replace', 'retire'].includes(e.action) &&
					e.expected === a.expected
			);
			if (prior) {
				check(
					prior.actor === a.actor &&
						prior.reason === a.reason &&
						prior.evidence === a.evidence
				);
				if (prior.action === 'retire') {
					check(!replacement);
					return 'cancel';
				}
				check(
					replacement &&
						r.approval.id === replacement.id &&
						r.approval.expiresAt === replacement.expiresAt
				);
				return 'retry';
			}
			check(!r.operation || r.operation === bound(b));
			if (!replacement) {
				log(r, 'retire', a);
				check(await save(before, r));
				return 'cancel';
			}
			const next = checkedApproval(replacement);
			check(!r.revoked && next.id !== r.approval.id);
			const value = await decode(r);
			log(r, 'replace', a);
			r.operation = undefined;
			r.sent = false;
			r.approval = next;
			await allow(r, 'approve', undefined, value);
			check(await save(before, r, true, true));
			return 'retry';
		}
	});
	const registry = createJobRegistry(jobs).on(kind, async (payload, ctx) => {
		const b = ctx.operation!;
		const operation = bound(b);
		const { r, before } = await load(b.businessKey);
		check(
			!r.operation &&
				r.reference === payload.reference &&
				r.digest === payload.digest
		);
		live(r);
		await allow(r, 'prepare');
		const end = await dispatchable(b);
		ctx.signal.throwIfAborted();
		r.operation = operation;
		check(await save(before, r, true, false, end));
		ctx.signal.throwIfAborted();
		await receiver(access(b, true, ctx.signal)).submit(
			operation,
			ctx.signal
		);
	});
	async function enqueue(key: string, input: T, approval: Approval) {
		const request = clone(input),
			reference = ref(key),
			ticket = checkedApproval(approval);
		const handle = { reference, digest: digest(reference, request) };
		const row: RecordBody = {
			...handle,
			authority,
			revision: 0,
			approval: ticket,
			sealed: null,
			sent: false,
			revoked: false,
			changes: []
		};
		await allow(row, 'approve', undefined, request);
		if (!(await storage.read(tenant, reference))) {
			await seal(row, request);
			await allow(row, 'approve', undefined, request);
			await save(null, row, true, true);
		}
		const { r } = await load(reference);
		live(r);
		check(
			r.digest === handle.digest &&
				r.approval.id === ticket.id &&
				r.approval.expiresAt === ticket.expiresAt
		);
		await allow(r, 'approve', undefined, request);
		return store.enqueue({
			kind,
			payload: handle,
			idempotencyKey: reference
		});
	}
	async function change(
		key: string,
		stage: 'revoke' | 'close' | 'rotate',
		raw: Audit
	) {
		const a = proof(raw),
			reference = ref(key),
			{ r, before } = await load(reference);
		check(r.sealed);
		await allow(r, stage, a);
		const id = operationId(tenant, reference);
		if (stage === 'rotate') await seal(r, await decode(r));
		if (stage === 'revoke') r.revoked = true;
		if (stage === 'close') {
			const current = await o.journal.read(tenant, id);
			if (current) {
				const job = await store.inspect(id);
				check(job.phase === 'done' || job.phase === 'canceled');
			} else check(r.revoked && !r.operation);
			r.sealed = null;
		}
		await allow(r, stage, a);
		log(r, stage, a);
		check(await save(before, r));
		if (stage === 'revoke' && (await o.journal.read(tenant, id)))
			await store.cancel!(id);
	}
	return {
		enqueue,
		worker: (
			options: Omit<
				CreateQueueWorkerOptions<JobMapFromDefinition<typeof jobs>>,
				'registry' | 'store' | 'retrySafe'
			> = {}
		) => createQueueWorker({ ...options, registry, store }),
		async inspect(key: string) {
			const { r } = await load(ref(key));
			await allow(r, 'inspect');
			const { sealed, ...meta } = r;
			return {
				...meta,
				retained: !!sealed,
				expired: r.approval.expiresAt <= Date.now(),
				jobId: operationId(tenant, r.reference)
			};
		},
		revoke: (key: string, a: Audit) => change(key, 'revoke', a),
		close: (key: string, a: Audit) => change(key, 'close', a),
		rotate: (key: string, a: Audit) => change(key, 'rotate', a),
		review: (a: JobReview & { replacement?: Approval }) => store.review(a),
		inspectJob: store.inspect,
		listReviews: () => store.listReviews(kind),
		reconcile: store.reconcile,
		cancel: store.cancel!,
		async recoveryReport(id: JobBinding['id']) {
			const job = await store.inspect(id);
			const { r, before } = await load(job.businessKey);
			await allow(r, 'inspect');
			const report = await store.recoveryReport(id);
			check((await storage.read(tenant, r.reference)) === before);
			return {
				...report,
				requestState: !r.sealed
					? 'closed'
					: r.revoked
						? 'revoked'
						: r.approval.expiresAt <= Date.now()
							? 'expired'
							: 'active',
				requestRevision: r.revision
			};
		}
	};
}
