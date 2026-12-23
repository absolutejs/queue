import {
	createAgency,
	allowAllPolicy,
	createMemoryAgencyStore,
	createMemoryAgencyResults
} from '@absolutejs/agency';
import { test, expect } from 'bun:test';
import { SQL } from 'bun';
import {
	createPostgresScheduleStore,
	createSyntheticScheduleStore,
	createManagedScheduler,
	scheduleMigration,
	type ScheduleTask,
	type ScheduleStore,
	type ManagedSchedule
} from '../src/managedScheduler';
import { createWakeScheduler } from '../src/wakeScheduler';

const definition = {
	configuration: 'v1',
	every: 100,
	enabled: true,
	ttlMs: 200
};
const review = {
	actor: 'ops',
	evidence: 'independent-proof',
	workersStopped: true as const
};
function fixture(
	store: ScheduleStore = createSyntheticScheduleStore({ synthetic: true })
) {
	const c = {
		now: 0,
		calls: [] as string[],
		result: 'unknown' as Awaited<ReturnType<ScheduleTask['lookup']>>,
		deny: ''
	};
	const client = createAgency({
		tenantId: 'tenant',
		authorize: () => true,
		policyRevision: () => '1',
		policy: allowAllPolicy(),
		store: createMemoryAgencyStore(),
		results: createMemoryAgencyResults(),
		now: () => c.now
	});
	const make = (extra: Partial<ScheduleTask> = {}, tenant = 'tenant') =>
		createManagedScheduler({
			tenant,
			id: 'schedule',
			configuration: 'v1',
			agency: store.durable
				? {
						tenant,
						client,
						durable: true,
						actor: { userId: 'user', agentId: 'bot', scopes: [] },
						effects: ['write'],
						executor: 'worker'
					}
				: undefined,
			store,
			synthetic: true,
			now: () => c.now,
			authorize: async (_, step) => step !== c.deny,
			verifyReview: async (change) => change.actor === 'ops',
			task: {
				prepare: async () => 'input',
				execute: async (o) => {
					c.calls.push(o.key);
				},
				lookup: async () => (store.durable ? 'complete' : c.result),
				...extra
			}
		});
	const worker = make();
	const init = async (d: ManagedSchedule = definition) =>
		worker.review({
			...review,
			action: 'configure',
			expected: 0,
			baseline: 0,
			definition: d
		});
	return { c, make, worker, init };
}
test('migration requires reviewed baseline and ignores disabled time', async () => {
	const { worker, c, init } = fixture();
	await expect(worker.tick()).rejects.toThrow();
	await expect(
		worker.review({
			...review,
			actor: 'bad',
			action: 'configure',
			definition,
			expected: 0
		})
	).rejects.toThrow();
	await init();
	c.now = 520;
	await worker.tick();
	expect((await worker.read())?.through).toBe(500);
	const rev = (await worker.read())!.revision;
	await worker.review({
		...review,
		action: 'configure',
		definition: { ...definition, enabled: false },
		expected: rev
	});
	c.now = 10000;
	expect(await worker.tick()).toBe('idle');
	await worker.review({
		...review,
		action: 'configure',
		definition,
		expected: rev + 1
	});
	expect(await worker.tick()).toBe('idle');
	await expect(
		worker.review({
			...review,
			action: 'configure',
			definition,
			expected: rev
		})
	).rejects.toThrow();
});
test('coalesce unexpired UTC cron and skip stale intervals', async () => {
	const { c, worker, init } = fixture();
	await init({
		configuration: 'v1',
		enabled: true,
		cron: '* * * * *',
		ttlMs: 5000
	});
	c.now = 245100;
	expect(await worker.tick()).toBe('skipped');
	c.now = 301000;
	expect(await worker.tick()).toBe('completed');
	expect((await worker.read())?.through).toBe(300000);
	const b = fixture();
	await b.init({ ...definition, catchUp: 'skip' });
	b.c.now = 450;
	expect(await b.worker.tick()).toBe('skipped');
});
test('uncertain start survives restart, cancellation, edit and review', async () => {
	const { c, worker, init, make } = fixture();
	await init();
	c.now = 100;
	const first = make({
		execute: async (o) => {
			c.calls.push(o.key);
			throw Error('private');
		}
	});
	expect(await first.tick()).toBe('review');
	c.now = 450;
	expect(await worker.tick()).toBe('review');
	const row = (await worker.read())!;
	await worker.review({
		...review,
		expected: row.revision,
		action: 'configure',
		definition
	});
	expect(await worker.tick()).toBe('review');
	expect(c.calls).toHaveLength(1);
	await worker.review({
		...review,
		expected: row.revision + 1,
		key: c.calls[0]!,
		action: 'no-effect'
	});
	expect(await worker.tick()).toBe('idle');
});
test('proven no effect or durable receiver reuses exact occurrence, lookup alone may close', async () => {
	for (const mode of ['complete', 'no-effect', 'idempotent'] as const) {
		const { c, init, make } = fixture();
		await init();
		c.now = 100;
		const task = make({
			...(mode === 'idempotent'
				? { durableIdempotency: true as const }
				: {}),
			execute: async (o) => {
				c.calls.push(o.key);
				throw Error();
			}
		});
		expect(await task.tick()).toBe('review');
		if (mode !== 'idempotent') c.result = mode;
		const after = make(
			mode === 'idempotent' ? { durableIdempotency: true } : {}
		);
		expect(await after.tick()).toBe('completed');
		expect(c.calls.length).toBe(mode === 'complete' ? 1 : 2);
		expect(new Set(c.calls).size).toBe(1);
	}
});
test('disable signals an active handler and never clears ambiguous work', async () => {
	const { init, make, c } = fixture();
	await init();
	c.now = 100;
	const entered = Promise.withResolvers<void>();
	const worker = make({
		execute: async (o) => {
			entered.resolve();
			await new Promise<void>((resolve) =>
				o.signal.addEventListener('abort', () => resolve(), {
					once: true
				})
			);
		}
	});
	const tick = worker.tick();
	await entered.promise;
	expect(await make().tick()).toBe('review');
	await worker.review({
		...review,
		action: 'configure',
		definition: { ...definition, enabled: false },
		expected: 3
	});
	expect(await tick).toBe('review');
	expect((await worker.read())?.pending?.cancelled).toBe(true);
});
test('a disabled or replaced unstarted occurrence cannot execute', async () => {
	const { c, init, worker } = fixture();
	await init();
	c.now = 100;
	c.deny = 'dispatch';
	await expect(worker.tick()).rejects.toThrow();
	const row = (await worker.read())!;
	await worker.review({
		...review,
		expected: row.revision,
		action: 'cancel',
		key: row.pending!.occurrence.key
	});
	c.deny = '';
	expect(await worker.tick()).toBe('idle');
	expect(c.calls).toHaveLength(0);
});
test('local restore keeps first baseline and validates before replacing state', async () => {
	let t = 0;
	const calls: string[] = [];
	const a = { id: 'a', tenant: 't', every: 100 };
	const b = { ...a, id: 'b' };
	const wake = createWakeScheduler({
		entries: [a, b],
		catchUp: 'once',
		tickMs: 10,
		now: () => t,
		wake: (e) => {
			calls.push(e.id);
			wake.disable('b');
		}
	});
	const old = wake.snapshot();
	t = 450;
	wake.restore(old);
	expect(() =>
		wake.restore({ entries: [{ entry: a }, { entry: a }] })
	).toThrow();
	expect(wake.list()).toHaveLength(2);
	expect(await wake.tick()).toBe(1);
	expect(calls).toEqual(['a']);
});
test.skipIf(!process.env.ABS_SYNC_TEST_DATABASE_URL)(
	'PostgreSQL store elects one worker, preserves starts and audit across lost commits',
	async () => {
		const db = new SQL(process.env.ABS_SYNC_TEST_DATABASE_URL!, { max: 4 });
		const schema = 'schedule_' + crypto.randomUUID().replaceAll('-', '');
		try {
			await db.unsafe('CREATE SCHEMA ' + schema);
			await db.begin(async (tx) => {
				await tx.unsafe('SET LOCAL search_path TO ' + schema);
				await tx.unsafe(scheduleMigration).simple();
			});
			const store = createPostgresScheduleStore({
				query: async (sql, args) => {
					const rows = await db.begin(async (tx) => {
						await tx.unsafe('SET LOCAL search_path TO ' + schema);
						return await tx.unsafe(sql, args);
					});
					if (
						args.length === 5 &&
						JSON.parse(args[4]!).action === 'complete'
					)
						throw Error('reply lost');
					return rows;
				}
			});
			const { worker, c, init, make } = fixture(store);
			await init();
			c.now = 100;
			await Promise.allSettled([worker.tick(), make().tick()]);
			expect(c.calls).toHaveLength(1);
			expect(await make().tick()).toBe('idle');
			expect((await make().read())?.lastCompleted).toBe(c.calls[0]!);
			expect(
				await db.unsafe(
					'SELECT * FROM ' + schema + '.absolute_queue_schedule_audit'
				)
			).toHaveLength(4);
			expect(await make({}, 'other').read()).toBeNull();
		} finally {
			await db.unsafe('DROP SCHEMA ' + schema + ' CASCADE');
			await db.close();
		}
	}
);
