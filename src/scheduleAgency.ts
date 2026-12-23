import { createHash } from 'node:crypto';
import type {
	ScheduleIdentity,
	ScheduleOccurrence,
	ManagedSchedulerOptions
} from './managedScheduler';
type Actor = {
	userId: string;
	agentId: string;
	scopes: readonly string[];
	organizationId?: string;
	delegationId?: string;
};
type Action = {
	action: string;
	actor: Actor;
	idempotencyKey: string;
	input: ScheduleOccurrence;
	resource: { type: string; id: string };
	effects: string[];
	expiresAt: number;
};
type Receipt = {
	actionId: string;
	status: string;
	executor: string;
	receiptId: string;
	resultDigest?: string;
};
type Client = {
	request(
		input: Action
	): Promise<{ action: { actionId: string }; decision: { kind: string } }>;
	issueLease(actionId: string): Promise<{ leaseId: string }>;
	execute<T>(options: {
		actionId: string;
		leaseId: string;
		executor: string;
		run: () => Promise<T>;
	}): Promise<{ receipt: Receipt; result: T }>;
	inspect(
		agentId: string
	): Promise<{
		actions: ReadonlyArray<{
			actionId: string;
			idempotencyKey?: string;
			input?: unknown;
			actor: Actor;
			action: string;
		}>;
		receipts: ReadonlyArray<Receipt>;
	}>;
};
export type ScheduleAgency = {
	client: Client;
	tenant: string;
	actor: Actor;
	executor: string;
	effects: readonly string[];
	durable: true;
};
function check(condition: unknown): asserts condition {
	if (!condition)
		throw Error('Schedule Agency binding or receipt unavailable');
}
function nonempty(v: unknown) {
	return typeof v === 'string' && !!v.trim() && v.length <= 512;
}
export function occurrenceFields(o: ScheduleOccurrence) {
	return [
		o.tenant,
		o.id,
		o.configuration,
		o.generation,
		o.key,
		o.due,
		o.expires,
		o.input
	];
}
export function scheduleAuthority(
	a: ScheduleAgency,
	tenant: string,
	queued: boolean
) {
	const { client, executor } = a;
	const actor = structuredClone(a.actor),
		effects = Array.from(a.effects);
	check(
		a.durable === true &&
			tenant === a.tenant &&
			[actor?.userId, actor?.agentId, executor, ...effects].every(
				nonempty
			) &&
			effects.length &&
			Array.isArray(actor.scopes) &&
			actor.scopes.every(nonempty) &&
			[
				client?.request,
				client?.issueLease,
				client?.execute,
				client?.inspect
			].every((f) => typeof f === 'function')
	);
	const binding = createHash('sha256')
		.update(
			JSON.stringify([
				tenant,
				actor.userId,
				actor.agentId,
				actor.organizationId,
				actor.delegationId,
				actor.scopes,
				effects,
				executor,
				queued
			])
		)
		.digest('hex');
	const request = (
		o: ScheduleOccurrence,
		phase: 'enqueue' | 'execute'
	): Action => ({
		action: 'queue.schedule.' + phase,
		actor: structuredClone(actor),
		effects: phase === 'enqueue' ? ['write'] : effects.slice(),
		resource: { type: 'schedule', id: o.id },
		input: structuredClone(o),
		expiresAt: o.expires,
		idempotencyKey: 'queue.schedule.' + phase + '.' + o.key
	});
	const verified = (r: Receipt, id: string) =>
		r.actionId === id &&
		r.status === 'succeeded' &&
		r.executor === executor &&
		nonempty(r.receiptId) &&
		nonempty(r.resultDigest);
	return {
		binding,
		async run(
			o: ScheduleOccurrence,
			phase: 'enqueue' | 'execute',
			guard: () => Promise<void>,
			work: () => Promise<void>
		) {
			await guard();
			const { action, decision } = await client.request(
				request(o, phase)
			);
			check(decision.kind === 'allow' && nonempty(action.actionId));
			const actionId = action.actionId;
			const { leaseId } = await client.issueLease(actionId);
			await guard();
			const { receipt, result } = await client.execute({
				actionId,
				leaseId,
				executor,
				run: async () => {
					await guard();
					await work();
					return { phase, key: o.key };
				}
			});
			check(
				verified(receipt, actionId) &&
					result?.key === o.key &&
					result.phase === phase
			);
			return receipt.receiptId;
		},
		async lookup(o: ScheduleOccurrence, phase: 'enqueue' | 'execute') {
			const expected = request(o, phase);
			const { actions, receipts } = await client.inspect(actor.agentId);
			const matched = actions.filter(
				(a) =>
					a.idempotencyKey === expected.idempotencyKey &&
					a.actor.userId === actor.userId &&
					a.actor.agentId === actor.agentId
			);
			if (!matched.length) return;
			const action = matched[0]!;
			check(
				matched.length === 1 &&
					action.action === expected.action &&
					action.input &&
					JSON.stringify(
						occurrenceFields(action.input as ScheduleOccurrence)
					) === JSON.stringify(occurrenceFields(o))
			);
			const found = receipts.filter(
				(r) => r.actionId === action.actionId
			);
			if (!found.length) return;
			check(found.length === 1 && verified(found[0]!, action.actionId));
			return found[0]!.receiptId;
		}
	};
}
type PolicyInput = {
	identity: ScheduleIdentity;
	step: string;
	occurrence?: ScheduleOccurrence;
};
export function createSchedulePolicy(options: {
	policy: {
		evaluate(
			id: string,
			input: PolicyInput
		): Promise<{
			allowed: boolean;
			tenantId: string;
			policyId: string;
			simulation: boolean;
			policyDigest: string;
		}>;
	};
	tenant: string;
	policyId: string;
	digest: () => Promise<string>;
}): ManagedSchedulerOptions['authorize'] {
	const { policy, tenant, policyId, digest } = options;
	check(
		nonempty(tenant) &&
			nonempty(policyId) &&
			typeof digest === 'function' &&
			typeof policy?.evaluate === 'function'
	);
	return async (identity, step, occurrence) => {
		if (
			identity.tenant !== tenant ||
			(occurrence && occurrence.tenant !== tenant)
		)
			return false;
		const d = await policy.evaluate(
			policyId,
			structuredClone({ identity, step, occurrence })
		);
		return (
			d.allowed === true &&
			d.simulation === false &&
			d.tenantId === tenant &&
			d.policyId === policyId &&
			nonempty(d.policyDigest) &&
			d.policyDigest === (await digest())
		);
	};
}
