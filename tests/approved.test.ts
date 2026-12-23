import { test, expect } from 'bun:test';
import {
	createApprovedJobQueue,
	createPostgresApprovedRequestStorage,
	approvedRequestMigration,
	jobReceiverMigration,
	createPostgresJobReceiver
} from '../src';
import {
	createPostgresJobJournal,
	protectedJobMigration
} from '@absolutejs/queue-postgres/drizzle';
import {
	createAgency,
	agencyPostgresSchemaSql,
	agencyResultsSql,
	createPostgresAgencyResults,
	createPostgresAgencyStore,
	createAgencyWebCryptoCodec,
	allowAllPolicy
} from '@absolutejs/agency';
import {
	createGitHubIssueReceiver,
	type GitHubIssueOperation
} from '@absolutejs/git/github-app';
const url = process.env.ABS_SYNC_TEST_DATABASE_URL;
const generate = () =>
	crypto.subtle.generateKey({ name: 'AES-GCM', length: 256 }, false, [
		'encrypt',
		'decrypt'
	]) as Promise<CryptoKey>;
const details = {
	repositoryFullName: 'org/project',
	repositoryId: 3,
	authorId: 2,
	title: 'approved',
	body: 'confidential fixture'
};
const audit = {
	actor: 'operator',
	reason: 'independently verified',
	evidence: 'ticket'
};
async function setup(db: Bun.SQL) {
	const tenant = crypto.randomUUID();
	const client = {
		async query<Row>(s: string, args: readonly unknown[] = []) {
			const rows = (await db.unsafe(s, [...args])) as Row[];
			return { rows, rowCount: rows.length };
		}
	};
	type Tx = {
		query: (s: string, args: string[]) => Promise<{ evidence: string }[]>;
	};
	const transaction = async <R>(fn: (tx: Tx) => Promise<R>) =>
		(await db.begin(
			async (tx) =>
				await fn({ query: async (s, args) => await tx.unsafe(s, args) })
		)) as R;
	const keys = new Map([
		['a', await generate()],
		['b', await generate()]
	]);
	const codec = (id: string) =>
		createAgencyWebCryptoCodec({
			activeKeyId: id,
			keys: new Map([[id, keys.get(id)!]])
		});
	const storage = createPostgresApprovedRequestStorage({ transaction });
	const journal = createPostgresJobJournal({
		query: async (s, args) => await db.unsafe(s, args)
	});
	const agency = createAgency({
		tenantId: tenant,
		policy: allowAllPolicy(),
		authorize: () => true,
		policyRevision: () => '1',
		store: createPostgresAgencyStore({ client, namespace: 'approved' }),
		results: createPostgresAgencyResults({
			client,
			tenantId: tenant,
			namespace: 'approved',
			codec: codec('a')
		})
	});
	const references = createPostgresJobReceiver<Tx>({ tenant, transaction });
	const c = {
		posts: 0,
		permitted: true,
		reconcile: true,
		lose: false,
		stop: false,
		row: {},
		before: async () => {},
		stages: [] as string[]
	};
	const make = (protection = codec('a'), configuration = 'config') =>
		createApprovedJobQueue<GitHubIssueOperation>({
			tenant,
			actor: { userId: 'user', agentId: 'agent', scopes: ['submit'] },
			executor: 'service',
			effects: ['write'],
			configuration,
			agency,
			journal,
			storage,
			durable: true,
			codec: protection,
			authorize: async () => true,
			verifyReview: async () => true,
			permit: async ({ stage }) => {
				c.stages.push(stage);
				return stage === 'reconcile'
					? c.reconcile
					: stage === 'dispatch'
						? c.permitted
						: true;
			},
			receiver: (request) =>
				createGitHubIssueReceiver({
					request,
					references,
					lease: async (_, method) => {
						if (method === 'POST') await c.before();
						return {
							installationToken: 'mock',
							expiresAt: Date.now() + 5000
						};
					},
					fetch: async (u, i) => {
						const root = 'https://api.github.com/repos/org/project';
						if (u === root)
							return Response.json({
								id: 3,
								full_name: 'org/project'
							});
						if (i?.method === 'POST') {
							c.posts++;
							c.row = {
								...JSON.parse(String(i.body)),
								id: 5,
								number: 1,
								user: { id: 2 },
								url: root + '/issues/1',
								repository_url: root
							};
							if (c.lose) throw Error('ack lost');
							return Response.json(c.row, { status: 201 });
						}
						return Response.json(c.row);
					}
				})
		});
	const ticket = { id: 'approval', expiresAt: Date.now() + 60000 };
	const q = make();
	const decision = async () => ({
		...audit,
		expected: (await q.inspect('key')).revision
	});
	return {
		q,
		make,
		c,
		keys,
		storage,
		tenant,
		journal,
		agency,
		references,
		codec,
		ticket,
		decision
	};
}
function scenario(
	name: string,
	run: (
		state: Awaited<ReturnType<typeof setup>>,
		db: Bun.SQL
	) => Promise<void>
) {
	test.skipIf(!url)(name, async () => {
		const db = new Bun.SQL(url!, { max: 4 });
		try {
			await db
				.unsafe(
					agencyPostgresSchemaSql('approved') +
						agencyResultsSql('approved') +
						approvedRequestMigration +
						jobReceiverMigration +
						protectedJobMigration
				)
				.simple();
			await run(await setup(db), db);
		} finally {
			await db.close();
		}
	});
}
scenario(
	'concurrent submission binds one protected request, strips plaintext and retains closure fences',
	async ({ q, make, c, storage, tenant, journal, ticket, decision }) => {
		const ids = await Promise.all(
			[q, make(), make()].map((x) => x.enqueue('key', details, ticket))
		);
		expect(new Set(ids).size).toBe(1);
		const id = ids[0]!;
		const r = await q.inspect('key');
		expect(JSON.parse((await journal.read(tenant, id))!).payload).toEqual({
			reference: r.reference,
			digest: r.digest
		});
		expect(await storage.read(tenant, r.reference)).not.toContain(
			details.body
		);
		await expect(q.enqueue('other', details, ticket)).rejects.toThrow();
		await expect(
			q.enqueue('key', { ...details, title: 'changed' }, ticket)
		).rejects.toThrow();
		await expect(
			make(undefined, 'other').enqueue('key', details, ticket)
		).rejects.toThrow();
		await expect(q.close('key', await decision())).rejects.toThrow();
		await Promise.all([q.worker().runOnce(), make().worker().runOnce()]);
		expect(c.posts).toBe(1);
		expect((await q.inspectJob(id)).phase).toBe('done');
		expect((await q.recoveryReport(id)).verified).toBe(true);
		await q.close('key', await decision());
		expect(
			JSON.parse((await storage.read(tenant, r.reference))!).sealed
		).toBeNull();
		await expect(q.enqueue('key', details, ticket)).rejects.toThrow();
	}
);
scenario(
	'verify encrypted rewrap before replacement and reject stale decisions',
	async ({ q, make, c, ticket, codec, decision, keys }) => {
		const id = await q.enqueue('key', details, ticket);
		const a = await decision();
		const rotated = make(
			createAgencyWebCryptoCodec({ activeKeyId: 'b', keys })
		);
		await expect(
			make({ ...codec('a'), seal: async () => 'broken' }).rotate('key', a)
		).rejects.toThrow();
		await rotated.rotate('key', a);
		await expect(q.revoke('key', a)).rejects.toThrow();
		await make(codec('b')).worker().runOnce();
		expect(c.posts).toBe(1);
		expect((await make(codec('b')).inspectJob(id)).phase).toBe('done');
	}
);
scenario(
	'revocation between repository and POST blocks transmission, requires reviewed no effect',
	async ({ q, c, ticket, decision }) => {
		const id = await q.enqueue('key', details, ticket);
		c.before = async () => {
			await q.revoke('key', await decision());
		};
		await q.worker().runOnce();
		expect(c.posts).toBe(0);
		expect((await q.inspectJob(id)).phase).toBe('review');
		await expect(q.close('key', await decision())).rejects.toThrow();
		await q.review({
			...audit,
			workersStopped: true as const,
			id,
			expected: (await q.inspectJob(id)).revision,
			decision: 'no-effect'
		});
		expect((await q.inspectJob(id)).phase).toBe('canceled');
		await q.close('key', await decision());
	}
);
scenario(
	'lost POST keeps protected data until separately authorized reconciliation after revocation',
	async ({ q, make, c, ticket, decision, references }) => {
		const id = await q.enqueue('key', details, ticket);
		c.lose = true;
		await q.worker().runOnce();
		await q.revoke('key', await decision());
		const op = (await q.inspect('key')).operation!;
		await references.remember(op, '5:1');
		const review = {
			...audit,
			workersStopped: true as const,
			id,
			expected: (await q.inspectJob(id)).revision,
			decision: 'confirm' as const
		};
		c.reconcile = false;
		await expect(make().review(review)).rejects.toThrow();
		await expect(q.close('key', await decision())).rejects.toThrow();
		c.reconcile = true;
		expect((await make().review(review)).phase).toBe('done');
		await q.close('key', await decision());
		expect(c.posts).toBe(1);
	}
);
scenario(
	'verified no effect requires a fresh approval and Agency lease for identical content',
	async ({ q, c, ticket, agency, journal, make }) => {
		const id = await q.enqueue('key', details, ticket);
		c.permitted = false;
		await q.worker().runOnce();
		const first = (await q.inspect('key')).operation;
		const review = {
			...audit,
			workersStopped: true as const,
			id,
			expected: (await q.inspectJob(id)).revision,
			decision: 'no-effect' as const
		};
		await expect(
			q.review({ ...review, replacement: ticket })
		).rejects.toThrow();
		const original = journal.commit;
		const retry = {
			...review,
			replacement: { ...ticket, id: 'replacement' }
		};
		journal.commit = async () => {
			throw Error('lost queue write');
		};
		await expect(q.review(retry)).rejects.toThrow();
		journal.commit = original;
		await expect(
			make().review({
				...review,
				replacement: { ...ticket, id: 'other' }
			})
		).rejects.toThrow();
		await make().review(retry);
		const actionId = (await agency.inspect()).actions[0]!.actionId;
		await expect(agency.issueLease(actionId)).rejects.toThrow();
		await agency.approve({
			actionId,
			approvedBy: 'user',
			approvedUntil: Date.now() + 60000
		});
		c.permitted = true;
		await q.worker().runOnce();
		const r = await q.inspect('key');
		expect(r.operation).not.toBe(first!);
		expect(r.changes[0]?.operation).toBe(first!);
		expect(c.posts).toBe(1);
		expect((await q.inspectJob(id)).phase).toBe('done');
	}
);
scenario(
	'expiry cancels pending work without a send',
	async ({ q, c, ticket, decision }) => {
		const id = await q.enqueue('key', details, {
			...ticket,
			expiresAt: Date.now() + 400
		});
		await Bun.sleep(450);
		await q.worker().runOnce();
		expect(c.posts).toBe(0);
		expect((await q.inspectJob(id)).phase).toBe('canceled');
		await q.close('key', await decision());
	}
);

scenario(
	'failed enqueue resumes exactly and does not expose orphaned request content',
	async ({ q, make, journal, ticket, c }) => {
		const commit = journal.commit;
		journal.commit = async () => {
			throw Error('unavailable');
		};
		await expect(q.enqueue('key', details, ticket)).rejects.toThrow();
		journal.commit = commit;
		await expect(
			make().enqueue('key', { ...details, title: 'other' }, ticket)
		).rejects.toThrow();
		const id = await make().enqueue('key', details, ticket);
		await make().worker().runOnce();
		expect((await q.recoveryReport(id)).verified).toBe(true);
		expect(c.posts).toBe(1);
	}
);
scenario(
	'approval fails closed when a key disappears or expires during the final lease',
	async ({ q, make, codec, ticket, c }) => {
		const id = await q.enqueue('key', details, ticket);
		await make(codec('b')).worker().runOnce();
		expect((await q.inspectJob(id)).phase).toBe('review');
		expect(c.posts).toBe(0);
	}
);
scenario('dispatch cannot outlive request expiry', async ({ q, ticket, c }) => {
	const id = await q.enqueue('key', details, {
		...ticket,
		expiresAt: Date.now() + 600
	});
	c.before = async () => {
		await Bun.sleep(650);
	};
	await q.worker().runOnce();
	expect(c.posts).toBe(0);
	expect((await q.inspectJob(id)).phase).not.toBe('done');
});
