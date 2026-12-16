import { expect, test } from 'bun:test';
import { absent, inspectSource, unknown, type Call } from '../src/queueSource';
const calls = (code: string) => {
	const found: Call[] = [];
	inspectSource(
		'app.tsx',
		"import {queue as jobs} from '@absolutejs/queue';\n" + code,
		(c) => found.push(c)
	);
	return found;
};
test('ignore comments, types, unrelated imports and shadowed bindings', () => {
	expect(
		calls(`import type {runQueueWorker} from '@absolutejs/queue';
 import {createQueueWorker} from 'other';
 function wrapper(jobs){jobs({})}
 const html=<div>jobs()</div>;
 // jobs({})
 runQueueWorker({});createQueueWorker({});`)
	).toEqual([]);
});
test('only report stable values and respect override order', () => {
	const result = calls(`const opts={concurrency:2}; opts.concurrency=0;
 jobs(opts); jobs({concurrency:0,...settings});
 jobs({...settings, concurrency:-1}); jobs({[key]: 3});
 jobs({get concurrency(){throw Error()}}); jobs({});`);
	expect(result.map((c) => c.concurrency)).toEqual([
		unknown,
		unknown,
		-1,
		unknown,
		unknown,
		absent
	]);
});
test('follow scoped constants and namespaces, leave imported configuration unknown', () => {
	const result = calls(`import * as q from '@absolutejs/queue';
 import {config} from './options';
 const build=q.createQueueWorker;
 const n=3 as const;
 build({concurrency:n,store:q.createInMemoryJobStore(def)});
 jobs(config);`);
	expect(result[0]).toMatchObject({
		api: 'createQueueWorker',
		concurrency: 3,
		store: { from: '@absolutejs/queue', name: 'createInMemoryJobStore' }
	});
	expect(result[1]).toMatchObject({
		concurrency: unknown,
		runWorker: unknown,
		store: unknown
	});
});
test('standalone worker aliases use the shared scanner and ignore type imports', () => {
	const result = calls(`import * as lib from '@absolutejs/queue';
 import {type runQueueWorker} from '@absolutejs/queue';
 runQueueWorker({concurrency:123});
 const worker=lib.createQueueWorker;
 worker({concurrency:8,store:lib.createInMemoryJobStore(def)});`);
	expect(result).toHaveLength(1);
	expect(result[0]).toMatchObject({
		api: 'createQueueWorker',
		concurrency: 8,
		store: { name: 'createInMemoryJobStore', from: '@absolutejs/queue' }
	});
});
