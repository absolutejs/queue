/** Trusted server values. Use opaque IDs and a revision covering every input
 * that can change the effect (including the environment and selected record). */
export type SimulationBinding = {
	action: string;
	actor: string;
	target: string;
	revision: string;
};
export type SimulationTicket = SimulationBinding & {
	id: string;
	expiresAt: number;
};
export type SimulationMode = 'dry-run' | 'live';
export type SimulationOutcome = 'completed' | 'failed';
export type SimulationStore = {
	/** Persist the review before returning it to the operator. */
	issue: (ticket: SimulationTicket) => Promise<void>;
	read: (id: string) => Promise<SimulationTicket | null>;
	/** Atomically record the start ONLY if this immutable ticket is still
	 * unclaimed and unexpired. A failed attempt is never automatically replayed. */
	claim: (ticket: SimulationTicket) => Promise<boolean>;
	finish: (
		ticket: SimulationTicket,
		outcome: SimulationOutcome
	) => Promise<void>;
};

export class SimulationRejected extends Error {
	constructor() {
		super('Review this action again before running it.');
		this.name = 'SimulationRejected';
	}
}

const valid = (value: unknown): value is string =>
	typeof value === 'string' && value.trim().length > 0;
const checked = ({ action, actor, target, revision }: SimulationBinding) => {
	if (![action, actor, target, revision].every(valid))
		throw new SimulationRejected();
	return { action, actor, target, revision };
};

/** A transaction adapter MUST roll back on rejection and propagate the same
 * error. Effect callbacks are never invoked in a dry run. Direct network calls,
 * global database handles and detached tasks cannot be intercepted. */
export const runSimulationDryRun = async <Tx, Result>(
	transaction: (run: (tx: Tx) => Promise<never>) => Promise<unknown>,
	simulate: (tx: Tx, effect: SimulationEffect) => Promise<Result>
): Promise<Result> => {
	const rollback = new Error('Simulation rollback');
	const output: Result[] = [];
	try {
		await transaction(async (tx) => {
			output.push(await simulate(tx, async () => undefined));
			throw rollback;
		});
	} catch (error) {
		if (error === rollback && output.length === 1)
			return output[0] as Result;
		throw error;
	}
	throw new Error('The simulation transaction did not propagate rollback');
};

export type SimulationEffect = <T>(
	execute: () => Promise<T>
) => Promise<T | undefined>;
export type SimulationOptions = {
	store: SimulationStore;
	/** Recheck server-side authorization and eligibility at both boundaries. */
	allowed: (binding: SimulationBinding) => Promise<boolean>;
	ttlMs?: number;
	now?: () => number;
};

/** Create once on the server. Re-resolve binding from current state on every
 * request. Only the opaque ticket ID goes to the client for confirmation. */
export const createSimulationRunner = ({
	store,
	allowed,
	ttlMs = 120_000,
	now = Date.now
}: SimulationOptions) => {
	if (!Number.isSafeInteger(ttlMs) || ttlMs <= 0)
		throw new RangeError('Invalid simulation lifetime');
	const review = async (binding: SimulationBinding) => {
		const current = checked(binding);
		if ((await allowed({ ...current })) !== true)
			throw new SimulationRejected();
		const ticket = {
			...current,
			id: crypto.randomUUID(),
			expiresAt: now() + ttlMs
		};
		await store.issue({ ...ticket });
		return { id: ticket.id, expiresAt: ticket.expiresAt };
	};
	const live = async <Result>(
		id: string,
		binding: SimulationBinding,
		execute: (effect: SimulationEffect) => Promise<Result>
	) => {
		const current = checked(binding);
		if (!valid(id) || (await allowed({ ...current })) !== true)
			throw new SimulationRejected();
		const ticket = await store.read(id);
		if (
			!ticket ||
			ticket.id !== id ||
			ticket.action !== current.action ||
			ticket.actor !== current.actor ||
			ticket.target !== current.target ||
			ticket.revision !== current.revision ||
			!Number.isSafeInteger(ticket.expiresAt) ||
			ticket.expiresAt <= now() ||
			(await store.claim({ ...ticket })) !== true
		)
			throw new SimulationRejected();
		let active = true;
		let outcome: SimulationOutcome = 'failed';
		try {
			if (ticket.expiresAt <= now()) throw new SimulationRejected();
			const result = await execute(async (run) => {
				if (!active) throw new SimulationRejected();
				return run();
			});
			outcome = 'completed';
			return result;
		} finally {
			active = false;
			await store.finish(ticket, outcome);
		}
	};
	return { review, live };
};
