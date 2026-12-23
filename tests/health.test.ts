import { describe, expect, it } from 'bun:test';
import { createHealthChecker } from '@absolutejs/health';
import { createQueueHealthChecks } from '../src/health';
import {
	createInMemoryJobStore,
	createJobRegistry,
	createQueueWorker,
	defineJobs,
	t
} from '../src/index';
import type { JobStore } from '../src/types';

const jobs = defineJobs({ 'mail.send': t.Object({ to: t.String() }) });
type Jobs = { 'mail.send': { to: string } };

const run = async (
	checks: ReturnType<typeof createQueueHealthChecks>,
	name: string
) => {
	const check = checks.find((entry) => entry.name === name);
	if (!check) throw new Error(`no ${name}`);
	return check.check();
};

describe('queue_backlog', () => {
	it('an empty queue is healthy; a due job grows late until it fails', async () => {
		const store = createInMemoryJobStore(jobs);
		let clock = 1_000_000;
		const checks = createQueueHealthChecks(
			{ store },
			{ graceMs: 0, now: () => clock }
		);
		expect(await run(checks, 'queue_backlog')).toMatchObject({
			message: 'no job is waiting',
			status: 'pass'
		});
		await store.enqueue({
			kind: 'mail.send',
			payload: { to: 'a' },
			runAt: clock
		});
		await store.enqueue({
			kind: 'mail.send',
			payload: { to: 'b' },
			runAt: clock + 3_600_000
		});
		expect((await run(checks, 'queue_backlog')).status).toBe('pass');
		clock += 6 * 60_000;
		expect(await run(checks, 'queue_backlog')).toMatchObject({
			message:
				'the oldest due job (mail.send) has waited 6 min (2 pending)',
			status: 'warn'
		});
		clock += 30 * 60_000;
		expect((await run(checks, 'queue_backlog')).status).toBe('fail');
	});

	it('a job scheduled for later is not late', async () => {
		const store = createInMemoryJobStore(jobs);
		const clock = 1_000_000;
		await store.enqueue({
			kind: 'mail.send',
			payload: { to: 'a' },
			runAt: clock + 60 * 60_000
		});
		const checks = createQueueHealthChecks(
			{ store },
			{ graceMs: 0, now: () => clock }
		);
		expect((await run(checks, 'queue_backlog')).message).toBe(
			'no job is waiting'
		);
	});

	it('a store that cannot say how late jobs are gets no backlog check', () => {
		const store: Pick<JobStore<Jobs>, 'countByStatus'> = {};
		const names = createQueueHealthChecks({ store }).map(
			(check) => check.name
		);
		expect(names).not.toContain('queue_backlog');
	});
});

describe('queue_worker', () => {
	it('passes while polling, warns on a failed poll, fails on three in a row', async () => {
		const store = createInMemoryJobStore(jobs);
		let broken = false;
		const flaky: JobStore<Jobs> = {
			...store,
			reapStuck: async (options) => {
				if (broken) throw new Error('connection refused');
				return store.reapStuck(options);
			}
		};
		const worker = createQueueWorker({
			retrySafe: 'read-only',
			pollIntervalMs: 5,
			registry: createJobRegistry(jobs),
			store: flaky
		});
		const checks = createQueueHealthChecks({ worker }, { graceMs: 0 });
		worker.start();
		await Bun.sleep(20);
		expect((await run(checks, 'queue_worker')).status).toBe('pass');
		broken = true;
		await worker.runOnce().catch(() => {});
		const metrics = worker.metrics();
		expect(metrics.failedPollsInRow).toBeGreaterThan(0);
		await Bun.sleep(40);
		expect(await run(checks, 'queue_worker')).toMatchObject({
			status: 'fail'
		});
		expect((await run(checks, 'queue_worker')).message).toEndWith(
			// The error's text can carry a host or a job's values: only
			// its kind is shown.
			'polls failed in a row: the store can’t be reached'
		);
		broken = false;
		await Bun.sleep(20);
		expect((await run(checks, 'queue_worker')).status).toBe('pass');
		await worker.stop();
		expect(await run(checks, 'queue_worker')).toMatchObject({
			message: 'the worker was stopped',
			status: 'fail'
		});
	});

	it('a store call that never returns fails the worker', async () => {
		const store = createInMemoryJobStore(jobs);
		const hung: JobStore<Jobs> = {
			...store,
			reapStuck: () => new Promise<number>(() => {})
		};
		const worker = createQueueWorker({
			retrySafe: 'read-only',
			pollIntervalMs: 5,
			registry: createJobRegistry(jobs),
			store: hung
		});
		worker.start();
		const checks = createQueueHealthChecks(
			{ worker },
			{ graceMs: 0, hungAfterMs: 30 }
		);
		await Bun.sleep(5);
		expect((await run(checks, 'queue_worker')).status).toBe('pass');
		await Bun.sleep(40);
		expect((await run(checks, 'queue_worker')).message).toStartWith(
			'a store call has not returned for'
		);
		void worker.stop();
	});

	it('a loop that stopped polling with nothing running fails', async () => {
		const worker = createQueueWorker({
			retrySafe: 'read-only',
			pollIntervalMs: 5,
			registry: createJobRegistry(jobs),
			store: createInMemoryJobStore(jobs)
		});
		await worker.runOnce();
		const frozen = {
			diagnostics: () => ({ mode: 'automatic' as const }),
			metrics: worker.metrics
		};
		let clock = Date.now();
		const checks = createQueueHealthChecks(
			{ worker: frozen },
			{ graceMs: 0, now: () => clock, stalledAfterMs: 1000 }
		);
		expect((await run(checks, 'queue_worker')).status).toBe('pass');
		clock += 2000;
		expect(await run(checks, 'queue_worker')).toMatchObject({
			message: 'no poll has finished for 2 s',
			status: 'fail'
		});
	});

	it('a worker in manual mode or disabled passes', async () => {
		const worker = createQueueWorker({
			retrySafe: 'read-only',
			registry: createJobRegistry(jobs),
			store: createInMemoryJobStore(jobs)
		});
		expect(
			(await run(createQueueHealthChecks({ worker }), 'queue_worker'))
				.message
		).toBe('runs jobs on demand (runOnce)');
	});
});

describe('queue_lease and queue_failures', () => {
	it('a job past its lease fails the lease check', async () => {
		const store = createInMemoryJobStore(jobs);
		const registry = createJobRegistry(jobs);
		const worker = createQueueWorker({
			retrySafe: 'read-only',
			leaseMs: 40,
			registry,
			store
		});
		// Exercise the exact warning and expiry boundaries without relying on timer jitter.
		let oldestActiveMs = 31;
		const checks = createQueueHealthChecks({
			worker: {
				...worker,
				metrics: () => ({
					...worker.metrics(),
					active: 1,
					oldestActiveMs
				})
			}
		});
		expect((await run(checks, 'queue_lease')).status).toBe('pass');
		oldestActiveMs = 32;
		expect((await run(checks, 'queue_lease')).status).toBe('warn');
		oldestActiveMs = 40;
		expect((await run(checks, 'queue_lease')).status).toBe('fail');
		expect((await run(checks, 'queue_lease')).message).toContain(
			'another worker may run it again'
		);
	});

	it('failures over the window warn and fail; dead letters warn', async () => {
		const store = createInMemoryJobStore(jobs);
		let failing = false;
		const registry = createJobRegistry(jobs).on('mail.send', () => {
			if (failing) throw new Error('smtp down');
		});
		const worker = createQueueWorker({
			retrySafe: 'read-only',
			concurrency: 20,
			registry,
			store,
			backoff: () => 0
		});
		let clock = 0;
		const checks = createQueueHealthChecks(
			{ store, worker },
			{ now: () => clock }
		);
		expect((await run(checks, 'queue_failures')).message).toBe(
			'no runs in the window'
		);
		for (let index = 0; index < 9; index += 1)
			await store.enqueue({
				kind: 'mail.send',
				payload: { to: `${index}` }
			});
		await worker.runOnce();
		failing = true;
		await store.enqueue({
			kind: 'mail.send',
			maxAttempts: 1,
			payload: { to: 'x' }
		});
		await worker.runOnce();
		clock = 1000;
		const warned = await run(checks, 'queue_failures');
		expect(warned.status).toBe('warn');
		expect(warned.message).toBe(
			'1 of 10 runs failed (10%); 1 job(s) gave up after their last attempt'
		);
		for (let index = 0; index < 10; index += 1)
			await store.enqueue({
				kind: 'mail.send',
				maxAttempts: 1,
				payload: { to: `f${index}` }
			});
		await worker.runOnce();
		clock = 2000;
		expect((await run(checks, 'queue_failures')).status).toBe('fail');
		clock = 2000 + 6 * 60_000;
		expect((await run(checks, 'queue_failures')).status).toBe('pass');
	});

	it('every check is described and runs under @absolutejs/health', async () => {
		const store = createInMemoryJobStore(jobs);
		const worker = createQueueWorker({
			retrySafe: 'read-only',
			registry: createJobRegistry(jobs),
			store
		});
		const checker = createHealthChecker({
			checks: createQueueHealthChecks(
				{ store, worker },
				{ audience: 'public', group: 'App' }
			)
		});
		const listed = checker.describe().checks;
		expect(listed.map((check) => check.name)).toEqual([
			'queue_worker',
			'queue_lease',
			'queue_backlog',
			'queue_failures',
			'queue_store',
			'queue_wakes'
		]);
		expect(
			listed.every((check) => check.source === '@absolutejs/queue')
		).toBe(true);
		expect(
			listed
				.filter((check) => check.audience === 'public')
				.map((check) => check.title)
		).toEqual(['Background jobs']);
		expect((await checker.run('readiness')).status).toBe('pass');
	});
});
