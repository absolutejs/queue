import { test, expect } from 'bun:test';
import {
	createJobRegistry,
	createInMemoryJobStore,
	createQueueWorker,
	createProtectedJobStore,
	createSyntheticJobJournal,
	defineJobs,
	t,
	type JobJournal,
	type JobBinding
} from '../src';
const jobs = defineJobs({ send: t.Object({ n: t.Number() }) });
const input = {
	kind: 'send' as const,
	payload: { n: 1 },
	idempotencyKey: 'payment-1'
};
const proof = {
	actor: 'ops',
	reason: 'provider reconciliation',
	evidence: 'case',
	workersStopped: true as const
};
const synthetic = () => createSyntheticJobJournal({ synthetic: true });
function fixture(journal: JobJournal = synthetic()) {
	const c = {
		calls: 0,
		grant: 'approval-1',
		result: 'confirmed' as 'no-effect' | 'unknown' | 'confirmed',
		allow: true,
		review: true,
		lease: 500,
		expires: 60000,
		receipt: 'provider-ref',
		scope: undefined as JobBinding | undefined,
		run: async (_signal: AbortSignal) => {}
	};
	const make = (tenant = 't') =>
		createProtectedJobStore({
			tenant,
			jobs,
			journal,
			synthetic: !journal.durable ? true : undefined,
			grant: async () => ({
				id: c.grant,
				expiresAt: Date.now() + c.expires
			}),
			authorize: async (_r, step) =>
				step === 'start' || step === 'renew' ? c.allow : true,
			verifyReview: async () => c.review,
			lookup: async (scope) => {
				c.scope = scope;
				return { status: c.result, evidence: c.receipt };
			}
		});
	const store = make();
	const registry = createJobRegistry(jobs).on(
		'send',
		async (_payload, ctx) => {
			c.calls++;
			expect(ctx.operation?.tenant).toBe('t');
			await c.run(ctx.signal);
		}
	);
	const worker = (s = store, handlerTimeoutMs?: number) =>
		createQueueWorker({
			registry,
			store: s,
			leaseMs: c.lease,
			handlerTimeoutMs,
			shutdownMs: 100
		});
	return { make, c, store, worker, registry };
}
test('ordinary workers fail closed without a journal or explicit retry safety', () => {
	const { registry, store } = fixture();
	expect(() =>
		createQueueWorker({ registry, store: createInMemoryJobStore(jobs) })
	).toThrow();
	expect(() =>
		createQueueWorker({ registry, store, retrySafe: 'read-only' })
	).toThrow();
});
test('protected enqueue binds exact request across completion, tenants and concurrent retries', async () => {
	const { store, worker, c, make } = fixture();
	await expect(
		store.enqueue({ ...input, idempotencyKey: undefined })
	).rejects.toThrow();
	const ids = await Promise.all(
		Array.from({ length: 12 }, () => make().enqueue(input))
	);
	expect(new Set(ids).size).toBe(1);
	await Promise.all([worker().runOnce(), worker(make()).runOnce()]);
	const id = ids[0]!;
	expect(await make().enqueue(input)).toBe(id);
	expect(await make('other').enqueue(input)).not.toBe(id);
	expect(await store.inspect(id)).toMatchObject({
		phase: 'done',
		receipt: c.receipt
	});
	expect(await store.inspect(id)).not.toHaveProperty('payload');
	for (const change of [
		{ runAt: 1 },
		{ payload: { n: 2 } },
		{ maxAttempts: 77 }
	])
		await expect(store.enqueue({ ...input, ...change })).rejects.toThrow();
	expect(c.calls).toBe(1);
});
for (const after of [true, false])
	test(
		'lost completion ' +
			(after ? 'after' : 'before') +
			' write cannot dispatch twice',
		async () => {
			const journal = synthetic(),
				save = journal.commit;
			journal.commit = async (...args) => {
				if (JSON.parse(args[3]).phase === 'done') {
					if (after) await save(...args);
					throw Error('private detail');
				}
				return save(...args);
			};
			const { store, c, make, worker } = fixture(journal);
			const id = await store.enqueue(input);
			const w = worker();
			await w.runOnce();
			await worker(make()).runOnce();
			expect((await store.inspect(id)).phase).toBe(
				after ? 'done' : 'review'
			);
			expect(c.calls).toBe(1);
			expect(w.diagnostics().uncertain).toBe(1);
			journal.commit = save;
			if (!after) {
				const [held] = await store.listReviews('send');
				expect(held?.id).toBe(id);
				await store.review({
					...proof,
					id,
					expected: held!.revision,
					decision: 'confirm'
				});
				expect((await store.inspect(id)).receipt).toBe(c.receipt);
			}
		}
	);
test('started failures need reviewed no effect and a new grant', async () => {
	const { c, store, worker } = fixture();
	c.run = async () => {
		throw Error('private');
	};
	const id = await store.enqueue(input);
	await worker().runOnce();
	const row = await store.inspect(id);
	expect(row.phase).toBe('review');
	expect(JSON.stringify(row)).not.toContain('private');
	const change = {
		...proof,
		id,
		expected: row.revision,
		decision: 'no-effect' as const
	};
	c.result = 'unknown';
	await expect(store.review(change)).rejects.toThrow();
	c.result = 'no-effect';
	c.review = false;
	await expect(store.review(change)).rejects.toThrow();
	c.review = true;
	await store.review(change);
	await expect(store.review(change)).rejects.toThrow();
	c.run = async () => {};
	c.result = 'confirmed';
	await worker().runOnce();
	expect(c.calls).toBe(1);
	c.grant = 'fresh';
	await Bun.sleep(c.lease + 20);
	await worker().runOnce();
	expect(c.calls).toBe(2);
	expect((await store.inspect(id)).phase).toBe('done');
});
test('adoption requires offline evidence and never dispatches ambiguous or completed work', async () => {
	const { store, c, worker } = fixture();
	c.review = false;
	await expect(
		store.adopt(input, { ...proof, legacyId: '1', disposition: 'pending' })
	).rejects.toThrow();
	c.review = true;
	for (const disposition of ['uncertain', 'confirmed', 'pending'] as const) {
		const job = { ...input, idempotencyKey: disposition };
		const id = await store.adopt(job, {
			...proof,
			legacyId: disposition,
			disposition
		});
		expect(await store.enqueue(job)).toBe(id);
		expect((await store.inspect(id)).phase).toBe(
			disposition === 'uncertain'
				? 'review'
				: disposition === 'confirmed'
					? 'done'
					: 'pending'
		);
	}
	await worker().runOnce();
	expect(c.calls).toBe(1);
});
test('renewal preserves ownership and cancellation interrupts a running handler', async () => {
	const { c, store, worker, make } = fixture();
	c.lease = 180;
	const entered = Promise.withResolvers<AbortSignal>();
	c.run = (signal) =>
		new Promise((resolve) => {
			entered.resolve(signal);
			signal.addEventListener('abort', () => resolve());
		});
	const id = await store.enqueue(input);
	const running = worker().runOnce();
	const signal = await entered.promise;
	await Bun.sleep(300);
	await worker(make()).runOnce();
	expect((await store.inspect(id)).phase).toBe('started');
	expect(await make().cancel!(id)).toBe(true);
	await running;
	expect(signal.aborted).toBe(true);
	expect((await store.inspect(id)).phase).toBe('review');
	expect(c.calls).toBe(1);
});
test('crashed starts expire into review and stale grants cannot commit', async () => {
	const { c, store, worker } = fixture();
	const id = await store.enqueue(input);
	const [j] = await store.claimDue({
		now: Date.now(),
		limit: 1,
		workerId: 'old',
		leaseMs: 100
	});
	await store.protectedJobs!.start(id, j!.claimToken!, 100);
	await Bun.sleep(130);
	await worker().runOnce();
	expect(c.calls).toBe(0);
	expect((await store.inspect(id)).phase).toBe('review');
	await expect(
		store.protectedJobs!.confirm(id, j!.claimToken!)
	).rejects.toThrow();
});
for (const why of ['timeout', 'stop', 'revocation', 'grant-expiry'])
	test(why + ' aborts and quarantines ignored signals', async () => {
		const { c, store, worker } = fixture();
		c.lease = 150;
		if (why === 'grant-expiry') c.expires = 80;
		const entered = Promise.withResolvers<AbortSignal>();
		c.run = (signal) => {
			entered.resolve(signal);
			return new Promise(() => {});
		};
		const id = await store.enqueue(input);
		const w = worker(store, why === 'timeout' ? 60 : 1500);
		const running = w.runOnce();
		const signal = await entered.promise;
		if (why === 'stop') await w.stop();
		if (why === 'revocation') c.allow = false;
		await running;
		expect(signal.aborted).toBe(true);
		expect((await store.inspect(id)).phase).toBe('review');
	});
test('no receipt, stale grant and denied dispatch fail closed', async () => {
	for (const field of ['unknown', 'expired', 'revoked']) {
		const { store, worker, c } = fixture();
		c.result = 'unknown';
		c.expires = field === 'expired' ? -1 : 60000;
		c.allow = field !== 'revoked';
		const id = await store.enqueue(input);
		await worker().runOnce();
		expect(c.calls).toBe(field === 'unknown' ? 1 : 0);
		expect((await store.inspect(id)).phase).not.toBe('done');
	}
});

async function exerciseLive(journal: JobJournal) {
	const { make, store, c, worker } = fixture(journal);
	const oldId = await store.adopt(
		{ ...input, idempotencyKey: 'old' },
		{ ...proof, legacyId: 'legacy', disposition: 'uncertain' }
	);
	expect((await make().inspect(oldId)).phase).toBe('review');
	const ids = await Promise.all(
		Array.from({ length: 10 }, () => make().enqueue(input))
	);
	expect(new Set(ids).size).toBe(1);
	const id = ids[0]!;
	const commit = journal.commit;
	journal.commit = async (...args) => {
		if (JSON.parse(args[3]).phase === 'done')
			throw Error('receipt persistence failure');
		return commit(...args);
	};
	await Promise.all([worker().runOnce(), worker(make()).runOnce()]);
	expect(c.calls).toBe(1);
	expect((await make().inspect(id)).phase).toBe('review');
	journal.commit = commit;
	expect(await make().reconcile(id)).toBe(true);
	expect((await make().recoveryReport(id)).receipt).toBe(true);
	expect(await make().enqueue(input)).toBe(id);
	await expect(
		make().enqueue({ ...input, payload: { n: 7 } })
	).rejects.toThrow();
	await worker(make()).runOnce();
	expect(c.calls).toBe(1);
	expect((await store.listReviews('send'))[0]?.id).toBe(oldId);
}
test.skipIf(!process.env.ABS_SYNC_TEST_DATABASE_URL)(
	'PostgreSQL protected cutover and lost completion across workers',
	async () => {
		const { createPostgresJobJournal, protectedJobMigration } =
			await import('@absolutejs/queue-postgres/drizzle');
		const db = new Bun.SQL(process.env.ABS_SYNC_TEST_DATABASE_URL!, {
			max: 4
		});
		const schema = 'protected_' + crypto.randomUUID().replaceAll('-', '');
		try {
			await db.unsafe('create schema ' + schema);
			await db.begin(async (tx) => {
				await tx.unsafe('set local search_path to ' + schema);
				await tx.unsafe(protectedJobMigration).simple();
			});
			const j = createPostgresJobJournal({
				query: async (sql, args) =>
					db.begin(async (tx) => {
						await tx.unsafe('set local search_path to ' + schema);
						return await tx.unsafe(sql, args);
					})
			});
			await exerciseLive(j);
		} finally {
			await db.unsafe('drop schema ' + schema + ' cascade');
			await db.close();
		}
	}
);
test.skipIf(!process.env.QUEUE_TEST_REDIS_URL)(
	'Redis protected cutover and lost completion across workers',
	async () => {
		const { createRedisJobJournal } = await import(
			'@absolutejs/queue-redis'
		);
		const clients = [
			new Bun.RedisClient(process.env.QUEUE_TEST_REDIS_URL!),
			new Bun.RedisClient(process.env.QUEUE_TEST_REDIS_URL!)
		];
		let n = 0;
		try {
			await exerciseLive(
				createRedisJobJournal({
					persistent: true,
					prefix: crypto.randomUUID(),
					client: {
						eval: async (script, keys, args) =>
							clients[n++ % 2]!.send('EVAL', [
								script,
								String(keys.length),
								...keys,
								...args
							])
					}
				})
			);
		} finally {
			for (const client of clients) client.close();
		}
	}
);
