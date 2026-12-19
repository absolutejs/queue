import { test, expect } from 'bun:test';
import {
	createSimulationRunner,
	runSimulationDryRun,
	SimulationRejected,
	type SimulationTicket,
	type SimulationEffect
} from '../src/simulation';
const binding = { actor: 'a', target: 'x', revision: 'v1', action: 'remind' };
const fixture = () => {
	let time = 0;
	let allow = true;
	const tickets = new Map<string, SimulationTicket>();
	const used = new Set<string>();
	const events: string[] = [];
	const runner = createSimulationRunner({
		now: () => time,
		ttlMs: 10,
		allowed: async () => allow,
		store: {
			issue: async (ticket) => {
				tickets.set(ticket.id, ticket);
			},
			read: async (id) => tickets.get(id) ?? null,
			claim: async (ticket) => {
				if (used.has(ticket.id)) return false;
				used.add(ticket.id);
				events.push('started');
				return true;
			},
			finish: async (_, outcome) => {
				events.push(outcome);
			}
		}
	});
	return {
		...runner,
		events,
		deny: () => {
			allow = false;
		},
		expire: () => {
			time = 10;
		}
	};
};
test('dry run discards transactional writes and suppresses effects', async () => {
	const rows: string[] = [];
	const result = await runSimulationDryRun<string[], number>(
		async (run) => {
			const copy = rows.slice();
			await run(copy);
			rows.push(...copy);
		},
		async (tx, effect) => {
			tx.push('preview');
			await effect(async () => rows.push('sent'));
			return tx.length;
		}
	);
	expect(result).toBe(1);
	expect(rows).toEqual([]);
	await expect(
		runSimulationDryRun(
			(run) => run(null),
			async () => {
				throw new Error('broken');
			}
		)
	).rejects.toThrow('broken');
	await expect(
		runSimulationDryRun(
			async () => {},
			async () => 1
		)
	).rejects.toThrow('rollback');
});
test('missing, changed, unauthorized and expired approvals cannot execute', async () => {
	const f = fixture();
	const { id } = await f.review(binding);
	const noop = async () => {
		throw new Error('should not execute');
	};
	for (const field of Object.keys(binding))
		await expect(
			f.live(id, { ...binding, [field]: 'changed' }, noop)
		).rejects.toThrow(SimulationRejected);
	await expect(f.live('missing', binding, noop)).rejects.toThrow(
		SimulationRejected
	);
	f.expire();
	await expect(f.live(id, binding, noop)).rejects.toThrow(SimulationRejected);
	const fresh = await f.review(binding);
	f.deny();
	await expect(f.live(fresh.id, binding, noop)).rejects.toThrow(
		SimulationRejected
	);
	await expect(f.review(binding)).rejects.toThrow(SimulationRejected);
	expect(f.events).toEqual([]);
});
test('concurrent confirmation only runs once and closes its effect scope', async () => {
	const f = fixture();
	const { id } = await f.review(binding);
	const effects: SimulationEffect[] = [];
	const run = () =>
		f.live(id, binding, async (effect) => {
			effects.push(effect);
			return effect(async () => f.events.push('sent'));
		});
	const results = await Promise.allSettled([run(), run()]);
	expect(
		results.filter((result) => result.status === 'fulfilled')
	).toHaveLength(1);
	expect(f.events).toEqual(['started', 'sent', 'completed']);
	await expect(effects[0]!(async () => 1)).rejects.toThrow(
		SimulationRejected
	);
});
test('failure is audited and consumes the confirmation', async () => {
	const f = fixture();
	const { id } = await f.review(binding);
	await expect(
		f.live(id, binding, async () => {
			throw new Error('send');
		})
	).rejects.toThrow('send');
	await expect(f.live(id, binding, async () => 1)).rejects.toThrow(
		SimulationRejected
	);
	expect(f.events).toEqual(['started', 'failed']);
});
