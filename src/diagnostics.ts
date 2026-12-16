import type { DiagnosticsProvider, Finding } from '@absolutejs/doctor';
import { manifestSchema } from '@absolutejs/manifest';
import { Value } from 'typebox/value';
import { lstatSync, readFileSync, readdirSync } from 'node:fs';
import { dirname, join, relative, sep } from 'node:path';
import { DEFAULT_CONCURRENCY, DEFAULT_RUN_WORKER } from './constants';
import {
	absent,
	unknown,
	queuePackage,
	inspectSource,
	type Call
} from './queueSource';
import type { manifest } from './manifest';

// Consume the emitted JSON. Importing the runtime manifest would pull in tool handlers.
const metadata = JSON.parse(
	readFileSync(join(import.meta.dir, 'manifest.json'), 'utf8')
) as typeof manifest;
const slot = metadata.slots!.store!;
type Result = Pick<Finding, 'status' | 'detail'>;
function checkStore(file: string, store: Call['store']): Result {
	if (store === absent)
		return {
			status: 'fail',
			detail: 'Supply a store implementing ' + slot.contract + '.'
		};
	if (store === unknown)
		return {
			status: 'skip',
			detail: 'Store wiring is dynamic or outside this module.'
		};
	const selected = slot.known
		?.map((s) => s.split('#')[0]!)
		.find(
			(name) => store.from === name || store.from.startsWith(name + '/')
		);
	if (!selected)
		return {
			status: 'skip',
			detail: 'Custom store. Runtime contract unverified.'
		};
	let implementations = metadata.implements;
	if (selected !== queuePackage) {
		try {
			const dir = dirname(file);
			const path = Bun.resolveSync(selected + '/manifest.json', dir);
			if (
				!path.endsWith('.json') ||
				!lstatSync(path).isFile() ||
				lstatSync(path).size > 1024 * 1024
			)
				throw Error();
			const data: unknown = JSON.parse(readFileSync(path, 'utf8'));
			if (
				!Value.Check(manifestSchema, data) ||
				data.identity.name !== selected
			)
				throw Error();
			implementations = data.implements;
		} catch {
			return {
				status: 'fail',
				detail:
					'Cannot verify ' +
					selected +
					'. Install a compatible adapter with a readable manifest.'
			};
		}
	}
	const impl = implementations?.find(
		(i) =>
			i.factory === store.name &&
			(i.from === store.from || store.from === selected)
	);
	if (!impl)
		return {
			status: 'skip',
			detail:
				'Factory is not documented for ' +
				slot.contract +
				'. Check custom wiring.'
		};
	if (impl.contract !== slot.contract)
		return {
			status: 'fail',
			detail:
				'Selected factory declares an incompatible contract. Expected ' +
				slot.contract +
				'.'
		};
	if (selected === queuePackage)
		return {
			status: 'ok',
			detail:
				'In-memory ' +
				slot.contract +
				'. Jobs are local to this process.'
		};
	try {
		Bun.resolveSync(store.from, dirname(file));
	} catch {
		return {
			status: 'fail',
			detail: 'Cannot resolve the selected ' + selected + ' entry point.'
		};
	}
	return {
		status: 'ok',
		detail:
			selected +
			' declares ' +
			slot.contract +
			'. Connectivity unverified.'
	};
}
function settings(call: Call): Result {
	const value = call.concurrency;
	if (value === unknown)
		return {
			status: 'skip',
			detail: 'Concurrency depends on runtime settings.'
		};
	const schema = metadata.settings.properties
		.concurrency as typeof metadata.settings.properties.concurrency & {
		minimum: number;
		maximum: number;
	};
	if (value !== absent && !Value.Check(schema, value))
		return {
			status: 'fail',
			detail:
				'Expected an integer from ' +
				schema.minimum +
				' to ' +
				schema.maximum +
				'.'
		};
	return {
		status: 'ok',
		detail:
			value === absent
				? 'Default concurrency is ' + DEFAULT_CONCURRENCY + '.'
				: 'Configured concurrency is ' + value + '.'
	};
}
function worker(call: Call): Result {
	if (call.api !== 'queue')
		return {
			status: 'ok',
			detail:
				call.api === 'runQueueWorker'
					? 'Standalone worker call found. Liveness unverified.'
					: 'Worker constructed in source. Startup unverified.'
		};
	const value = call.runWorker;
	if (value === unknown)
		return {
			status: 'skip',
			detail: 'Worker mode depends on runtime settings.'
		};
	if (
		value !== absent &&
		!Value.Check(metadata.settings.properties.runWorker, value)
	)
		return {
			status: 'fail',
			detail: 'Expected a boolean runWorker setting.'
		};
	if (value === absent ? DEFAULT_RUN_WORKER : value)
		return {
			status: 'ok',
			detail: 'In-process worker enabled in configuration. Startup unverified.'
		};
	const { store } = call;
	const local =
		typeof store !== 'symbol' &&
		metadata.implements?.some(
			(i) =>
				i.from === store.from &&
				i.factory === store.name &&
				i.contract === slot.contract
		);
	return local
		? {
				status: 'warn',
				detail: 'In-process worker disabled. Another process cannot drain this memory store. Check for a worker sharing this instance.'
			}
		: {
				status: 'skip',
				detail: 'In-process worker disabled. Verify a separate worker consumes the same store.'
			};
}
const ignored = new Set([
	'node_modules',
	'target',
	'dist',
	'build',
	'coverage',
	'test',
	'tests',
	'__tests__',
	'fixtures',
	'vendor'
]);
const provider: DiagnosticsProvider = {
	contract: 1,
	check(ctx) {
		const checks: Finding[] = [];
		const dirs = [ctx.root];
		let truncated = false;
		let entries = 0,
			bytes = 0,
			skipped = 0;
		const limit = () => [
			...checks,
			{
				id: 'limit',
				label: 'Queue discovery',
				status: 'warn' as const,
				detail: 'Scan incomplete. Run from a smaller project directory.'
			}
		];
		for (const dir of dirs) {
			for (const entry of readdirSync(dir, { withFileTypes: true }).sort(
				(a, b) => a.name.localeCompare(b.name)
			)) {
				if (++entries > 50000 || ctx.signal.aborted) return limit();
				const name = entry.name;
				if (name.startsWith('.')) continue;
				const file = join(dir, name);
				if (entry.isDirectory()) {
					if (!ignored.has(name)) dirs.push(file);
					continue;
				}
				if (
					!entry.isFile() ||
					!/\.[cm]?[jt]sx?$/.test(name) ||
					/\.(test|spec|d)\.[cm]?[jt]sx?$/.test(name)
				)
					continue;
				const calls: Call[] = [];
				try {
					const size = lstatSync(file).size;
					if (size > 1024 * 1024) {
						skipped++;
						continue;
					}
					if ((bytes += size) > 32 * 1024 * 1024) return limit();
					const code = readFileSync(file, 'utf8');
					if (!code.includes(queuePackage)) continue;
					inspectSource(file, code, (call) => {
						if (checks.length + calls.length * 3 >= 96) {
							truncated = true;
							return;
						}
						calls.push(call);
					});
				} catch {
					skipped++;
					continue;
				}
				const path = relative(ctx.root, file).split(sep).join('/');
				for (const call of calls) {
					const id =
						'call.' +
						Bun.SHA256.hash(path + '#' + call.offset, 'hex').slice(
							0,
							20
						);
					const label =
						path
							.replace(
								/[\x00-\x1f\x7f-\x9f\u2028-\u202e\u2066-\u2069]/g,
								'?'
							)
							.slice(-80) +
						':' +
						call.line;
					checks.push(
						{
							id: id + '.concurrency',
							label: label + ' concurrency',
							...settings(call)
						},
						{
							id: id + '.worker',
							label: label + ' worker',
							...worker(call)
						},
						{
							id: id + '.store',
							label: label + ' store',
							...checkStore(file, call.store)
						}
					);
				}
				if (truncated) return limit();
			}
		}
		if (skipped)
			checks.push({
				id: 'partial',
				label: 'Queue discovery',
				status: 'warn',
				detail:
					skipped +
					' source files were too large or could not be inspected.'
			});
		if (!checks.length && ctx.scope !== 'quick')
			checks.push({
				id: 'wiring',
				label: 'Queue wiring',
				status: 'skip',
				detail: 'No directly imported Queue calls found. Runtime wiring unverified.'
			});
		return checks;
	}
};
export default provider;
