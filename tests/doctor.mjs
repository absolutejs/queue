// Run after building, against an installed tarball and both real store adapters.
import assert from 'node:assert/strict';
import {
	existsSync,
	mkdtempSync,
	mkdirSync,
	writeFileSync,
	readFileSync,
	rmSync,
	renameSync
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import pkg from '../package.json';
const root = mkdtempSync(join(tmpdir(), 'queue-doctor-'));
const write = (name, text) => writeFileSync(join(root, name), text);
const framework = process.argv.includes('--framework');
const archive = process.env.QUEUE_TARBALL
	? resolve(process.env.QUEUE_TARBALL)
	: join(root, 'queue.tgz');
function run(cwd, args, exit = 0) {
	const p = Bun.spawnSync([process.execPath, ...args], {
		cwd,
		env: { ...process.env, TELEMETRY_OFF: '1' }
	});
	assert.equal(
		p.exitCode,
		exit,
		p.stderr.toString().slice(-500) + p.stdout.toString().slice(-1400)
	);
	return p.stdout.toString();
}
function report(args = ['--queue'], exit = 0) {
	const command = framework ? ['absolute', 'doctor'] : ['absolute-doctor'];
	const result = run(root, ['run', ...command, ...args, '--json'], exit);
	assert(!result.includes('PRIVATE_MARKER'));
	assert(!existsSync(join(root, 'executed')));
	const checks = JSON.parse(result).checks;
	assert(
		!checks.some(
			(c) => c.label === 'Diagnostics provider' && c.status === 'fail'
		),
		result
	);
	return checks;
}
function check(checks, field, status, detail) {
	const finding = checks.find((c) => c.label.endsWith(' ' + field));
	assert.equal(finding?.status, status, JSON.stringify(checks));
	if (detail) assert.match(finding.detail, detail);
}
const imports =
	"import {queue as jobs,createInMemoryJobStore as memory} from '@absolutejs/queue';\n";
function app(code) {
	write(
		'app.ts',
		imports +
			"await Bun.write(import.meta.dir+'/executed','1');throw Error('PRIVATE_MARKER');\n" +
			code
	);
}
try {
	if (!process.env.QUEUE_TARBALL)
		run(join(import.meta.dir, '..'), [
			'pm',
			'pack',
			'--ignore-scripts',
			'--filename',
			archive
		]);
	const deps = Object.fromEntries(
		[
			'@absolutejs/doctor',
			'@absolutejs/compute',
			'@absolutejs/queue-redis',
			'@absolutejs/queue-postgres',
			'elysia'
		].map((n) => [n, pkg.devDependencies[n]])
	);
	if (framework) deps['@absolutejs/absolute'] = '0.20.0-beta.515';
	write(
		'package.json',
		JSON.stringify({
			private: true,
			dependencies: { ...deps, '@absolutejs/queue': 'file:' + archive }
		})
	);
	run(root, ['install', '--ignore-scripts', '--omit', 'optional']);
	app(
		"import {createWakeScheduler} from '@absolutejs/queue'; createWakeScheduler({wake(){}})"
	);
	check(report(), 'schedule', 'warn', /Local scheduling/);
	app(
		"import {createManagedScheduler} from '@absolutejs/queue'; createManagedScheduler({tenant:'t'})"
	);
	check(report(['--queue'], 1), 'schedule', 'fail', /Provide tenant/);
	app('jobs({store:memory(def),registry})');
	check(report(['--queue'], 1), 'safety', 'fail', /retrySafe/);
	app(
		"import {createProtectedJobStore} from '@absolutejs/queue';createProtectedJobStore({tenant:'t'})"
	);
	check(report(['--queue'], 1), 'protection', 'fail', /journal/);
	app(
		"import {createAgencyJobStore} from '@absolutejs/queue';createAgencyJobStore({tenant:'t'})"
	);
	check(report(['--queue'], 1), 'protection', 'fail', /Agency/);
	app(
		"import {createApprovedJobQueue} from '@absolutejs/queue'; createApprovedJobQueue({tenant:'t'})"
	);
	check(report(['--queue'], 1), 'requests', 'fail', /codec/);
	app('// jobs({ concurrency: -1 })\nfunction other(jobs){jobs({})}');
	assert(
		report().some((c) => c.status === 'skip' && c.label === 'Queue wiring')
	);
	app(
		'const store=memory(def);const concurrency=4; const opts={retrySafe:"read-only",concurrency,registry,store} as const; jobs(opts)'
	);
	const local = report();
	check(local, 'store', 'ok', /memory/);
	check(local, 'worker', 'ok', /enabled/);
	check(local, 'concurrency', 'ok', /4/);
	app('jobs({retrySafe:"read-only",store:memory(def),runWorker:false})');
	check(report(), 'worker', 'warn', /cannot drain/);
	for (const [from, factory] of [
		['@absolutejs/queue-postgres/postgres', 'createPostgresJobStore'],
		['@absolutejs/queue-postgres/neon', 'createNeonJobStore'],
		['@absolutejs/queue-redis', 'createRedisJobStore']
	]) {
		app(
			'import {' +
				factory +
				" as make} from '" +
				from +
				"'; const store=make(secret);jobs({retrySafe:'read-only',registry,store,runWorker:false})"
		);
		const detailed = report();
		check(detailed, 'store', 'ok', /Connectivity unverified/);
		check(detailed, 'worker', 'skip', /separate/);
		check(detailed, 'concurrency', 'ok', /Default/);
	}
	write('plugin.ts', "export {queue as useJobs} from '@absolutejs/queue';");
	mkdirSync(join(root, 'db'));
	write(
		'db/store.ts',
		"import {createRedisJobStore as make} from '@absolutejs/queue-redis';export const store=make(secret);throw Error('PRIVATE_MARKER');"
	);
	write(
		'options.ts',
		"import {store} from './db/store.js';export default {retrySafe:'read-only',store,concurrency:7,runWorker:false} as const;"
	);
	write(
		'app.ts',
		"import {useJobs} from './plugin';import options from './options';useJobs(options)"
	);
	const linked = report();
	write(
		'tsconfig.json',
		JSON.stringify({
			compilerOptions: {
				baseUrl: '.',
				paths: { '@/*': ['./*'], '~/store': ['./db/store'] }
			}
		})
	);
	write(
		'options.ts',
		"import {store} from '~/store';export default {retrySafe:'read-only',store,concurrency:9,runWorker:false};"
	);
	write(
		'app.ts',
		"import {useJobs} from '@/plugin';import options from '@/options';useJobs(options)"
	);
	const aliased = report();
	check(aliased, 'store', 'ok', /queue-redis/);
	check(aliased, 'concurrency', 'ok', /9/);
	check(aliased, 'worker', 'skip', /separate/);
	const preset = 'node_modules/@team/config';
	mkdirSync(join(root, preset), { recursive: true });
	write(
		preset + '/package.json',
		JSON.stringify({
			name: '@team/config',
			version: '1.0.0',
			exports: { './bun': './bun.json' }
		})
	);
	write(
		preset + '/bun.json',
		JSON.stringify({
			compilerOptions: {
				paths: { '@/*': ['./*'], '~/store': ['./db/store'] }
			}
		})
	);
	write(
		'tsconfig.json',
		JSON.stringify({
			extends: '@team/config/bun',
			compilerOptions: { baseUrl: '.' }
		})
	);
	const inherited = report();
	check(inherited, 'store', 'ok', /queue-redis/);
	check(inherited, 'concurrency', 'ok', /9/);
	check(inherited, 'aliases', 'warn', /Bun/);
	write('db/tsconfig.json', '{"extends":"./tsconfig.json"}');
	check(report(), 'discovery', 'warn', /tsconfig.json/);
	rmSync(join(root, 'db/tsconfig.json'));
	write('tsconfig.json', '{"compilerOptions":{"paths":{"@/*":["./*"]}}}');
	check(linked, 'store', 'ok', /queue-redis/);
	check(linked, 'worker', 'skip', /separate/);
	check(linked, 'concurrency', 'ok', /7/);
	write(
		'options.ts',
		"import {store} from './db/store';export default {retrySafe:'read-only',store,concurrency:0};"
	);
	check(report(undefined, 1), 'concurrency', 'fail');
	write(
		'options.ts',
		"import {store} from './db/store';export default {retrySafe:'read-only',store};"
	);
	const adapter = join(root, 'node_modules/@absolutejs/queue-redis');
	const nested = join(root, 'db/node_modules/@absolutejs');
	mkdirSync(nested, { recursive: true });
	renameSync(adapter, join(nested, 'queue-redis'));
	check(report(), 'store', 'ok', /queue-redis/);
	renameSync(join(nested, 'queue-redis'), adapter + '-hidden');
	check(report(undefined, 1), 'store', 'fail', /compatible adapter/);
	renameSync(adapter + '-hidden', adapter);
	// Replace a fixture file by rename to leave Bun's hardlinked cache untouched.
	const file = join(adapter, 'dist/manifest.json');
	const original = readFileSync(file, 'utf8');
	const invalidAdapter = JSON.parse(original);
	invalidAdapter.implements[0].contract = 'other/store';
	renameSync(file, file + '.held');
	writeFileSync(file, JSON.stringify(invalidAdapter));
	check(report(undefined, 1), 'store', 'fail', /incompatible contract/);
	rmSync(file);
	renameSync(file + '.held', file);
	app('jobs({registry})');
	check(report(undefined, 1), 'store', 'fail', /Supply/);
	app('jobs({retrySafe:"read-only",store:memory(def),concurrency:0})');
	check(report(undefined, 1), 'concurrency', 'fail');
	app(
		'jobs({retrySafe:"read-only",registry,store:memory(def),concurrency:1000})'
	);
	check(report(), 'concurrency', 'ok');
	if (!framework) check(report([]), 'concurrency', 'ok');
	write('invalid.ts', imports + 'jobs({');
	assert(
		report().some(
			(c) => c.label === 'Queue discovery' && c.status === 'warn'
		)
	);
	rmSync(join(root, 'invalid.ts'));

	app(
		'jobs({store:choose(),runWorker:enabled(),concurrency:process.env.PRIVATE_MARKER})'
	);
	for (const key of ['worker', 'concurrency', 'store'])
		check(report(), key, 'skip');
	app('jobs({concurrency:0, ...dynamic})');
	check(report(), 'concurrency', 'skip');
	app(
		"jobs({...dynamic, concurrency:1.5, runWorker:'PRIVATE_MARKER',store:null})"
	);
	const invalid = report(undefined, 1);
	for (const key of ['worker', 'concurrency', 'store'])
		check(invalid, key, 'fail');
	assert(
		!report(['--metadata-only']).some((c) =>
			c.id.includes('/provider/call.')
		)
	);
	app(
		"import * as q from '@absolutejs/queue'; q.runQueueWorker({retrySafe:'read-only',store:memory(def),concurrency:1001})"
	);
	check(report(undefined, 1), 'concurrency', 'fail');
	check(report(undefined, 1), 'worker', 'ok', /Standalone/);
	report(['--compute']);
	app('jobs({retrySafe:"read-only",registry,store:memory(def)})');
	run(root, ['run', 'absolute-compute', 'init', 'sum']);
	write('sum.ts', readFileSync(join(root, 'sum.ts'), 'utf8') + '// drift\n');
	report(['--compute'], 1);
	check(report(), 'store', 'ok');
	check(report(['--queue', '--compute'], 1), 'store', 'ok');
	console.log(
		'Queue Doctor passed including real adapter manifests, dynamic configuration and isolated Compute failures.'
	);
} finally {
	rmSync(root, { recursive: true, force: true });
}
