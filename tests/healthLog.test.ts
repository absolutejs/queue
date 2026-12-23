import { afterEach, beforeEach, describe, expect, it } from 'bun:test';
import {
	clearQueueHealthLog,
	createQueueHealthChecks,
	queueFailureKind,
	queueHealthEvents
} from '../src/health';
import {
	createInMemoryJobStore,
	createJobRegistry,
	createQueueWorker,
	defineJobs,
	t
} from '../src/index';
import { httpWake } from '../src/wakeScheduler';
import type { JobStore } from '../src/types';

const jobs = defineJobs({ 'mail.send': t.Object({ to: t.String() }) });
type Jobs = { 'mail.send': { to: string } };

beforeEach(() => clearQueueHealthLog());
afterEach(() => clearQueueHealthLog());

const check = async (
	checks: ReturnType<typeof createQueueHealthChecks>,
	name: string
) => {
	const found = checks.find((entry) => entry.name === name);
	if (!found) throw new Error(`no ${name}`);
	return found.check();
};

describe('queue_store', () => {
	it('a store that refuses the login fails at once and says so without its text', async () => {
		const inner = createInMemoryJobStore(jobs);
		const store: JobStore<Jobs> = {
			...inner,
			claimDue: async () => {
				throw Object.assign(
					new Error(
						'password authentication failed for user "queue" at db.internal'
					),
					{ code: '28P01' }
				);
			}
		};
		const worker = createQueueWorker({
			retrySafe: 'read-only',
			registry: createJobRegistry(jobs),
			store
		});
		await worker.runOnce().catch(() => undefined);
		expect(
			queueHealthEvents('store').filter(
				(event) => event.key === 'claimDue'
			)
		).toMatchObject([{ kind: 'credentials', ok: false }]);
		const checks = createQueueHealthChecks(
			{ store, worker },
			{ graceMs: 0 }
		);
		const result = await check(checks, 'queue_store');
		expect(result.status).toBe('fail');
		expect(result.message).toBe(
			'The job store failed: it refuses the app’s credentials (claimDue)'
		);
		const workerResult = await check(checks, 'queue_worker');
		expect(JSON.stringify(workerResult.message)).not.toContain(
			'db.internal'
		);
	});
});

describe('httpWake', () => {
	it('a POST that never answers times out, and the URL stays out of the error', async () => {
		const hanging = ((_url: string, init?: RequestInit) =>
			new Promise<Response>((_, reject) =>
				init?.signal?.addEventListener('abort', () =>
					reject(init.signal?.reason)
				)
			)) as typeof fetch;
		const error = await httpWake(hanging, { timeoutMs: 20 })({
			id: 'nightly',
			url: 'https://hooks.example/wake?token=secret'
		} as never).catch((caught: unknown) => caught);
		expect(queueFailureKind(error)).toBe('timeout');

		const refusing = (async () =>
			new Response('', { status: 503 })) as unknown as typeof fetch;
		const refused = await httpWake(refusing)({
			id: 'nightly',
			url: 'https://hooks.example/wake?token=secret'
		} as never).catch((caught: unknown) => caught);
		expect(String(refused)).not.toContain('secret');
		expect(queueFailureKind(refused)).toBe('down');
	});
});
