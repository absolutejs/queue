import { expect, test } from 'bun:test';
import {
	createInMemoryJobStore,
	createJobRegistry,
	createQueueWorker,
	defineJobs,
	NonRetryableJobError,
	t,
	type JobFailureOutcome
} from '../src';

const jobs = defineJobs({ task: t.Object({}) });
test('reports the accepted retry time and final one-based attempt', async () => {
	const store = createInMemoryJobStore(jobs);
	const id = await store.enqueue({
		kind: 'task',
		payload: {},
		maxAttempts: 2
	});
	const seen: (JobFailureOutcome | undefined)[] = [];
	const worker = createQueueWorker({
		retrySafe: 'read-only',
		store,
		backoff: () => 0,
		registry: createJobRegistry(jobs).on('task', async () => {
			throw Error('fail');
		}),
		onError: (_, job, outcome) => {
			expect(job?.id).toBe(id);
			seen.push(outcome);
		}
	});
	await worker.runOnce();
	expect(seen).toEqual([
		{
			attempt: 1,
			status: 'retrying',
			retryAt: (await store.get?.(id))?.runAt ?? -1
		}
	]);
	await worker.runOnce();
	expect(seen[1]).toEqual({ attempt: 2, status: 'dead' });
});
test('permanent and single-attempt failures report dead immediately', async () => {
	for (const permanent of [true, false]) {
		const store = createInMemoryJobStore(jobs);
		await store.enqueue({
			kind: 'task',
			payload: {},
			maxAttempts: permanent ? 5 : 1
		});
		const seen: (JobFailureOutcome | undefined)[] = [];
		const worker = createQueueWorker({
			retrySafe: 'read-only',
			store,
			registry: createJobRegistry(jobs).on('task', async () => {
				throw permanent
					? new NonRetryableJobError('stop')
					: Error('no retries');
			}),
			onError: (_, __, outcome) => seen.push(outcome)
		});
		await worker.runOnce();
		expect(seen).toEqual([{ attempt: 1, status: 'dead' }]);
	}
});
test('a rejected fence cannot announce a terminal transition', async () => {
	const store = createInMemoryJobStore(jobs);
	await store.enqueue({ kind: 'task', payload: {}, maxAttempts: 1 });
	const seen: (JobFailureOutcome | undefined)[] = [];
	const worker = createQueueWorker({
		retrySafe: 'read-only',
		store: { ...store, failClaim: async () => false },
		registry: createJobRegistry(jobs).on('task', async () => {
			throw Error('lost lease');
		}),
		onError: (_, __, outcome) => seen.push(outcome)
	});
	await worker.runOnce();
	expect(seen).toEqual([]);
});
