import { describe, expect, it } from 'bun:test';
import {
	createInMemoryJobStore,
	createJobRegistry,
	createQueueWorker,
	defineJobs,
	t
} from '../src/index';

const jobs = defineJobs({
	work: t.Object({ ms: t.Number(), name: t.String() })
});

const setup = (concurrency: number) => {
	const store = createInMemoryJobStore(jobs);
	const events: string[] = [];
	let running = 0;
	let peak = 0;
	const registry = createJobRegistry(jobs).on('work', async (payload) => {
		running += 1;
		peak = Math.max(peak, running);
		events.push(`start ${payload.name}`);
		await Bun.sleep(payload.ms);
		events.push(`end ${payload.name}`);
		running -= 1;
	});
	const worker = createQueueWorker({
		retrySafe: 'read-only',
		concurrency,
		pollIntervalMs: 10,
		registry,
		store
	});
	return { events, peak: () => peak, store, worker };
};

describe('the automatic loop fills free slots while other jobs run (0.11.1)', () => {
	it('a slow job does not hold back jobs behind it', async () => {
		const { events, store, worker } = setup(2);
		await store.enqueue({
			kind: 'work',
			payload: { ms: 400, name: 'slow' }
		});
		await store.enqueue({
			kind: 'work',
			payload: { ms: 20, name: 'fast-1' }
		});
		await store.enqueue({
			kind: 'work',
			payload: { ms: 20, name: 'fast-2' }
		});
		await store.enqueue({
			kind: 'work',
			payload: { ms: 20, name: 'fast-3' }
		});
		worker.start();
		await Bun.sleep(200);
		// All three fast jobs ran through the second slot while the slow one ran.
		expect(events).toContain('end fast-3');
		expect(events).not.toContain('end slow');
		await worker.stop();
		expect(events.at(-1)).toBe('end slow');
	});

	it('never runs more than its concurrency', async () => {
		const { peak, store, worker } = setup(3);
		for (let index = 0; index < 12; index += 1)
			await store.enqueue({
				kind: 'work',
				payload: { ms: 15 + (index % 4) * 10, name: `${index}` }
			});
		worker.start();
		await Bun.sleep(300);
		await worker.stop();
		expect(peak()).toBe(3);
		expect((await store.countByStatus?.())?.done).toBe(12);
	});

	it('stop waits for jobs the loop started', async () => {
		const { events, store, worker } = setup(2);
		await store.enqueue({ kind: 'work', payload: { ms: 100, name: 'a' } });
		worker.start();
		await Bun.sleep(30);
		await worker.stop();
		expect(events).toEqual(['start a', 'end a']);
		expect(worker.metrics().active).toBe(0);
	});

	it('drain stops new claims but lets running jobs finish', async () => {
		const { events, store, worker } = setup(1);
		await store.enqueue({ kind: 'work', payload: { ms: 60, name: 'a' } });
		worker.start();
		await Bun.sleep(20);
		worker.drain();
		await store.enqueue({ kind: 'work', payload: { ms: 10, name: 'b' } });
		await Bun.sleep(120);
		expect(events).toEqual(['start a', 'end a']);
		await worker.stop();
	});

	it('runOnce still waits for the jobs it claimed', async () => {
		const { events, store, worker } = setup(2);
		await store.enqueue({ kind: 'work', payload: { ms: 50, name: 'a' } });
		expect(await worker.runOnce()).toBe(1);
		expect(events).toEqual(['start a', 'end a']);
	});
});
