import { test, expect } from 'bun:test';
import {
	createAgency,
	allowAllPolicy,
	createMemoryAgencyStore,
	createMemoryAgencyResults
} from '@absolutejs/agency';
import {
	createManagedScheduler,
	createSyntheticScheduleStore,
	type ScheduleOccurrence
} from '../src/managedScheduler';
import {
	adoptSchedule,
	inventorySchedules,
	startScheduleSupervisor
} from '../src/scheduleHost';
import { createSchedulePolicy } from '../src/scheduleAgency';

function setup(queued = false) {
	const c = {
		now: 100,
		calls: 0,
		allow: true,
		done: true,
		job: undefined as ScheduleOccurrence | undefined,
		work: async (_signal: AbortSignal) => {}
	};
	const client = createAgency({
		tenantId: 't',
		authorize: () => c.allow,
		policyRevision: () => '1',
		policy: allowAllPolicy(),
		store: createMemoryAgencyStore(),
		results: createMemoryAgencyResults(),
		now: () => c.now
	});
	const store = createSyntheticScheduleStore({ synthetic: true });
	const options = {
		tenant: 't',
		id: 's',
		now: () => c.now,
		configuration: 'v1',
		store,
		synthetic: true as const,
		agency: {
			tenant: 't',
			client,
			durable: true as const,
			actor: { userId: 'user', agentId: 'bot', scopes: ['execute'] },
			effects: ['write'],
			executor: 'worker'
		},
		authorize: async () => true,
		verifyReview: async () => true,
		enqueue: queued
			? async (o: ScheduleOccurrence) => {
					c.job = o;
				}
			: undefined,
		task: {
			prepare: async () => 'original',
			execute: async ({ signal }: { signal: AbortSignal }) => {
				c.calls++;
				await c.work(signal);
			},
			lookup: async () =>
				c.done ? ('complete' as const) : ('unknown' as const)
		}
	};
	const scheduler = createManagedScheduler(options);
	const entry = inventorySchedules({
		tenant: 't',
		wake: { entries: [{ entry: { tenant: 't', id: 's', every: 100 } }] }
	})[0]!;
	const adopt = () =>
		adoptSchedule({
			scheduler,
			entry,
			baseline: 0,
			ttlMs: 10000,
			workersStopped: true,
			actor: 'admin',
			evidence: 'proof',
			configuration: 'v1',
			catchUp: 'latest',
			review: async () => true
		});
	return { c, scheduler, adopt, options, client, entry };
}
test('Agency required for durable stores and bound to the right tenant', () => {
	const { options } = setup();
	expect(() =>
		createManagedScheduler({
			...options,
			agency: undefined,
			store: { ...options.store, durable: true }
		})
	).toThrow();
	expect(() =>
		createManagedScheduler({ ...options, tenant: 'wrong' })
	).toThrow();
});
test('inventory blocks duplicates, unsupported fanout and repeated adoption', async () => {
	const { entry, adopt } = setup();
	const rows = inventorySchedules({
		tenant: 't',
		sync: [{ name: 's', pattern: '* * * * *' }],
		rag: [{ id: 's', intervalMs: 20 }]
	});
	expect(rows.every((r) => r.issues.includes('duplicate'))).toBe(true);
	entry.issues = rows[1]!.issues;
	await expect(adopt()).rejects.toThrow();
	entry.issues = [];
	await adopt();
	await expect(adopt()).rejects.toThrow();
});
test('Agency denial and missing checkpoint cannot complete work', async () => {
	const { adopt, scheduler, c } = setup();
	await adopt();
	c.allow = false;
	expect(await scheduler.tick()).toBe('review');
	expect(c.calls).toBe(0);
	const b = setup();
	await b.adopt();
	b.c.done = false;
	expect(await b.scheduler.tick()).toBe('review');
	b.c.done = true;
	expect(await b.scheduler.tick()).toBe('review');
	expect(b.c.calls).toBe(1);
});
test('restart recovers Agency receipt after failed Queue completion without a second effect', async () => {
	const { adopt, scheduler, c, options } = setup();
	await adopt();
	const save = options.store.commit;
	options.store.commit = async (r, s, a) => {
		if (a.action === 'complete') throw Error();
		return save(r, s, a);
	};
	expect(await scheduler.tick()).toBe('review');
	const restarted = createManagedScheduler(options);
	expect(await restarted.tick()).toBe('completed');
	expect((await restarted.read())?.lastReceipt).toBeTruthy();
	expect(c.calls).toBe(1);
});
test('separate enqueue and worker receipts, exact job and current permission', async () => {
	const { adopt, scheduler, c, client } = setup(true);
	await adopt();
	expect(await scheduler.tick()).toBe('queued');
	expect(await scheduler.tick()).toBe('review');
	await expect(
		scheduler.processJob({ ...c.job!, input: 'other' })
	).rejects.toThrow();
	await scheduler.processJob(c.job!);
	await scheduler.processJob(c.job!);
	expect((await client.inspect()).receipts).toHaveLength(2);
	expect(c.calls).toBe(1);
	expect(await scheduler.tick()).toBe('completed');
	await expect(scheduler.processJob(c.job!)).rejects.toThrow();
});
test('disabled queue blocks a delayed worker', async () => {
	const { adopt, scheduler, c } = setup(true);
	await adopt();
	await scheduler.tick();
	const row = (await scheduler.read())!;
	await scheduler.review({
		action: 'configure',
		actor: 'ops',
		evidence: 'disabled',
		definition: { ...row.definition, enabled: false },
		expected: row.revision
	});
	await expect(scheduler.processJob(c.job!)).rejects.toThrow();
	expect(c.calls).toBe(0);
});
test('shutdown is bounded, retains claim, signals worker and never overlaps ticks', async () => {
	const { adopt, scheduler, c } = setup();
	await adopt();
	const entered = Promise.withResolvers<AbortSignal>(),
		release = Promise.withResolvers<void>();
	c.work = async (signal) => {
		entered.resolve(signal);
		await release.promise;
	};
	const s = startScheduleSupervisor({
		scheduler,
		intervalMs: 1,
		tickTimeoutMs: 5000,
		shutdownMs: 15
	});
	const signal = await entered.promise;
	try {
		expect(await s.stop()).toEqual({ drained: false, unresolved: true });
		expect(signal.aborted).toBe(true);
		expect((await scheduler.read())?.pending?.phase).toBe('started');
	} finally {
		release.resolve();
	}
	await Bun.sleep(25);
	expect(c.calls).toBe(1);
	expect(s.status().active).toBe(false);
});
test('live Policy rejects simulation, stale digest and wrong tenant', async () => {
	const decision = {
		tenantId: 't',
		policyId: 'p',
		allowed: true,
		policyDigest: 'v1',
		simulation: false
	};
	const check = createSchedulePolicy({
		tenant: 't',
		policyId: 'p',
		digest: async () => 'v1',
		policy: { evaluate: async () => decision }
	});
	const id = { tenant: 't', id: 's' };
	expect(await check(id, 'execute')).toBe(true);
	for (const change of [
		{ simulation: true },
		{ policyDigest: 'v2' },
		{ tenantId: 'other' }
	]) {
		Object.assign(
			decision,
			{ simulation: false, policyDigest: 'v1' },
			change
		);
		expect(await check(id, 'execute')).toBe(false);
	}
});
test('legacy row cannot dispatch before stopped-worker cutover', async () => {
	const { options, scheduler, c } = setup();
	const legacy = createManagedScheduler({ ...options, agency: undefined });
	const definition = {
		configuration: 'v1',
		every: 100,
		enabled: true,
		ttlMs: 1000
	};
	const change = {
		definition,
		action: 'configure' as const,
		actor: 'ops',
		evidence: 'record',
		expected: 0
	};
	await legacy.review({ ...change, workersStopped: true, baseline: 0 });
	expect(await scheduler.tick()).toBe('review');
	await expect(
		scheduler.review({ ...change, expected: 1 })
	).rejects.toThrow();
	await scheduler.review({ ...change, expected: 1, workersStopped: true });
	expect(await scheduler.tick()).toBe('idle');
	c.now += 100;
	expect(await scheduler.tick()).toBe('completed');
});
test('supervisor timeout aborts a stalled handler without reopening the occurrence', async () => {
	const { adopt, scheduler, c } = setup();
	await adopt();
	const timedOut = Promise.withResolvers<void>();
	c.work = async (signal) => {
		await new Promise<void>((resolve) =>
			signal.addEventListener('abort', () => resolve(), { once: true })
		);
		throw Error('stopped');
	};
	const s = startScheduleSupervisor({
		scheduler,
		intervalMs: 100,
		tickTimeoutMs: 60,
		shutdownMs: 1000,
		report(status) {
			if (status === 'timeout') timedOut.resolve();
		}
	});
	await timedOut.promise;
	expect(await s.stop()).toEqual({ drained: true, unresolved: true });
	expect(c.calls).toBe(1);
});
