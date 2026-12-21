import { test, expect } from 'bun:test';
import { createPool, bindTask } from '@absolutejs/compute';
import { defineJobs, createJobRegistry, t, runHandlerOnce } from '../src';
import task from './computeReply';

test('bounded Compute handler writes only confirmed results and recovers', async () => {
	const pool = createPool({
		isolation: 'process',
		maxWorkers: 1,
		maxReplyBytes: 256
	});
	const jobs = defineJobs({ report: t.Object({ size: t.Number() }) });
	const writes: string[] = [];
	const registry = createJobRegistry(jobs).on(
		'report',
		bindTask(pool, task).handler((result) => {
			writes.push(result);
		})
	);
	try {
		await expect(
			runHandlerOnce(registry, 'report', { size: 1024 })
		).rejects.toThrow('maxReplyBytes');
		expect(writes).toEqual([]);
		await runHandlerOnce(registry, 'report', { size: 2 });
		expect(writes).toEqual(['xx']);
	} finally {
		await pool.close();
	}
});
