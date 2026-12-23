import { test, expect } from 'bun:test';
import {
	createAgency,
	createMemoryAgencyStore,
	createMemoryAgencyResults,
	allowAllPolicy,
	createPostgresAgencyStore,
	agencyPostgresSchemaSql,
	createPostgresAgencyResults,
	agencyResultsSql
} from '@absolutejs/agency';
import { createGitHubIssueReceiver } from '@absolutejs/git/github-app';
import {
	createAgencyJobStore,
	createSyntheticJobJournal,
	createPostgresJobReceiver,
	jobReceiverMigration,
	jobReceiverOperation,
	defineJobs,
	t,
	createQueueWorker,
	createJobRegistry,
	type JobBinding,
	type JobJournal,
	type JobReceiverEvidence
} from '../src';

const jobs = defineJobs({ issue: t.Object({ title: t.String() }) });
const input = {
	kind: 'issue' as const,
	payload: { title: 'test' },
	idempotencyKey: 'id'
};
const proof = {
	actor: 'operator',
	workersStopped: true as const,
	evidence: 'case',
	reason: 'checked'
};
function setup(
	journal: JobJournal = createSyntheticJobJournal({ synthetic: true }),
	storage = {
		store: createMemoryAgencyStore() as Parameters<
			typeof createAgency
		>[0]['store'],
		results: createMemoryAgencyResults() as Parameters<
			typeof createAgency
		>[0]['results']
	}
) {
	const c = {
		calls: 0,
		revision: '1',
		stopped: true,
		run: async (_b: JobBinding, _s: AbortSignal) => {},
		lookup: async (operation: string): Promise<JobReceiverEvidence> => ({
			operation,
			status: 'confirmed',
			evidence: 'ref'
		})
	};
	const agency = () =>
		createAgency({
			...storage,
			tenantId: 't',
			policy: allowAllPolicy(),
			policyRevision: () => c.revision,
			authorize: () => true
		});
	const make = (configuration = '1') =>
		createAgencyJobStore({
			tenant: 't',
			jobs,
			journal,
			synthetic: journal.durable ? undefined : true,
			durable: true,
			configuration,
			executor: 'worker',
			actor: { userId: 'u', agentId: 'a', scopes: ['create'] },
			effects: ['write'],
			agency: agency(),
			authorize: async () => true,
			verifyReview: async () => c.stopped,
			lookup: (op) => c.lookup(op)
		});
	const registry = createJobRegistry(jobs).on('issue', async (_, ctx) => {
		c.calls++;
		await c.run(ctx.operation!, ctx.signal);
	});
	const run = () =>
		createQueueWorker({ store: make(), registry, leaseMs: 600 }).runOnce();
	return { make, run, c, agency, journal };
}
test('claim bound to actor configuration and exact receiver evidence', async () => {
	const { make, c, run } = setup();
	const id = await make().enqueue(input);
	await expect(make('changed').enqueue(input)).rejects.toThrow();
	await Promise.all([run(), run()]);
	expect(c.calls).toBe(1);
	expect((await make().recoveryReport(id)).verified).toBe(true);
	c.lookup = async (operation) => ({
		operation,
		status: 'confirmed',
		evidence: 'other'
	});
	expect((await make().recoveryReport(id)).verified).toBe(false);
	expect((await make().inspect(id)).phase).toBe('done');
});
test('review resumes after Agency confirmation without running the handler or review twice', async () => {
	const { make, c, run, agency, journal } = setup();
	c.run = async () => {
		throw Error('lost');
	};
	const id = await make().enqueue(input);
	await run();
	expect(await make().reconcile(id)).toBe(false);
	const review = {
		...proof,
		id,
		expected: (await make().inspect(id)).revision,
		decision: 'confirm' as const
	};
	c.stopped = false;
	await expect(make().review(review)).rejects.toThrow();
	c.stopped = true;
	const commit = journal.commit;
	journal.commit = async () => {
		throw Error('offline');
	};
	await expect(make().review(review)).rejects.toThrow();
	journal.commit = commit;
	expect((await agency().inspect()).reviews.length).toBe(1);
	await expect(
		make().review({ ...review, reason: 'different' })
	).rejects.toThrow();
	expect((await make().review(review)).phase).toBe('done');
	expect((await agency().inspect()).reviews.length).toBe(1);
	expect(c.calls).toBe(1);
});
test('mismatched receiver and missing evidence never complete and no effect requires approval', async () => {
	const { make, c, run, agency } = setup();
	const id = await make().enqueue(input);
	c.lookup = async () => ({
		operation: 'other',
		status: 'confirmed',
		evidence: 'ref'
	});
	await run();
	expect((await make().inspect(id)).phase).toBe('review');
	c.lookup = async (operation) => ({ operation, status: 'no-effect' });
	await make().review({
		...proof,
		id,
		expected: (await make().inspect(id)).revision,
		decision: 'no-effect'
	});
	const a = agency(),
		actionId = (await a.inspect()).actions[0]!.actionId;
	await expect(a.issueLease(actionId)).rejects.toThrow();
	await a.approve({
		actionId,
		approvedBy: 'u',
		approvedUntil: Date.now() + 60000
	});
	c.lookup = async (operation) => ({
		operation,
		status: 'confirmed',
		evidence: 'second'
	});
	await run();
	expect((await make().inspect(id)).phase).toBe('done');
	expect(c.calls).toBe(2);
});
test('changed Agency policy aborts a running handler', async () => {
	const { make, c, run } = setup();
	c.run = async (_, s) => {
		c.revision = '2';
		await new Promise<void>((resolve) =>
			s.addEventListener('abort', () => resolve())
		);
	};
	const id = await make().enqueue(input);
	await run();
	expect((await make().inspect(id)).phase).toBe('review');
});
const url = process.env.ABS_SYNC_TEST_DATABASE_URL;
test.skipIf(!url)(
	'PostgreSQL effect and reference isolation, verified GitHub restart',
	async () => {
		const db = new Bun.SQL(url!, { max: 4 });
		try {
			const { protectedJobMigration, createPostgresJobJournal } =
				await import('@absolutejs/queue-postgres/drizzle');
			await db
				.unsafe(
					agencyPostgresSchemaSql('jobs') +
						agencyResultsSql('jobs') +
						protectedJobMigration +
						jobReceiverMigration +
						'CREATE TABLE writes (n integer);'
				)
				.simple();
			const journal = createPostgresJobJournal({
				query: async (sql, args) => await db.unsafe(sql, args)
			});
			const client = {
				async query<Row>(sql: string, args: readonly unknown[] = []) {
					const rows = (await db.unsafe(sql, [...args])) as Row[];
					return { rows, rowCount: rows.length };
				}
			};
			const objects = new Map<string, unknown>();
			const { c, make, run } = setup(journal, {
				store: createPostgresAgencyStore({ client, namespace: 'jobs' }),
				results: createPostgresAgencyResults({
					client,
					namespace: 'jobs',
					tenantId: 't',
					codec: {
						async seal(k, v) {
							objects.set(k, v);
							return 'opaque';
						},
						async open(k) {
							return objects.get(k);
						}
					}
				})
			});
			type Tx = {
				query: (
					s: string,
					args: string[]
				) => Promise<{ evidence: string }[]>;
			};
			const receiver = createPostgresJobReceiver<Tx>({
				tenant: 't',
				transaction: async <R>(fn: (tx: Tx) => Promise<R>) =>
					(await db.begin(
						async (tx) =>
							await fn({
								query: async (s, args) =>
									await tx.unsafe(s, args)
							})
					)) as R
			});
			const key = 'f'.repeat(64);
			await expect(
				receiver.apply(key, 'r', async (tx) => {
					await tx.query('INSERT INTO writes VALUES(1)', []);
					throw Error();
				})
			).rejects.toThrow();
			expect((await receiver.lookup(key)).status).toBe('unknown');
			await Promise.all(
				[1, 2, 3].map(() =>
					receiver.apply(key, 'r', async (tx) => {
						await tx.query('INSERT INTO writes VALUES(1)', []);
					})
				)
			);
			expect((await db.unsafe('select * from writes')).length).toBe(1);
			expect((await receiver.lookup(key)).status).toBe('confirmed');
			await expect(receiver.remember(key, 'r')).rejects.toThrow();
			let row = {},
				posts = 0;
			const github = createGitHubIssueReceiver({
				request: async () => ({
					repositoryFullName: 'org/project',
					authorId: 2,
					repositoryId: 3,
					title: 'test',
					body: 'details'
				}),
				lease: async () => ({
					installationToken: 'offline',
					expiresAt: Date.now() + 5000
				}),
				references: receiver,
				fetch: async (u, i) => {
					const repo = 'https://api.github.com/repos/org/project';
					if (u === repo)
						return Response.json({
							id: 3,
							full_name: 'org/project'
						});
					if (i?.method === 'POST') {
						posts++;
						row = {
							...JSON.parse(String(i.body)),
							id: 5,
							number: 1,
							user: { id: 2 },
							repository_url: repo,
							url: repo + '/issues/1'
						};
						return Response.json(row, { status: 201 });
					}
					return Response.json(row);
				}
			});
			c.run = (b, s) => github.submit(jobReceiverOperation(b), s);
			c.lookup = github.lookup;
			const id = await make().enqueue(input);
			const commit = journal.commit;
			journal.commit = async (...args) =>
				JSON.parse(args[3]).phase === 'done' ? false : commit(...args);
			await run();
			journal.commit = commit;
			expect((await make().inspect(id)).phase).toBe('review');
			expect(await make().reconcile(id)).toBe(true);
			await run();
			expect(posts).toBe(1);
		} finally {
			await db.close();
		}
	}
);

test('revoked queue access during Agency dispatch stops the handler and retains the claim', async () => {
	const journal = createSyntheticJobJournal({ synthetic: true });
	let starts = 0,
		calls = 0;
	const agency = createAgency({
		tenantId: 't',
		policy: allowAllPolicy(),
		authorize: () => true,
		policyRevision: () => '1',
		store: createMemoryAgencyStore(),
		results: createMemoryAgencyResults()
	});
	const store = createAgencyJobStore({
		tenant: 't',
		agency,
		actor: { userId: 'u', agentId: 'a', scopes: ['create'] },
		executor: 'worker',
		configuration: 'v',
		jobs,
		journal,
		synthetic: true,
		durable: true,
		effects: ['write'],
		authorize: async (_, step) => step !== 'start' || ++starts === 1,
		verifyReview: async () => true,
		lookup: async (operation) => ({ operation, status: 'unknown' })
	});
	const registry = createJobRegistry(jobs).on('issue', async () => {
		calls++;
	});
	const id = await store.enqueue(input);
	await createQueueWorker({ store, registry }).runOnce();
	expect(calls).toBe(0);
	expect((await store.inspect(id)).phase).toBe('review');
	expect((await agency.inspect()).pending).toHaveLength(1);
});
