import { scanCalls } from '@absolutejs/doctor/source';
import type { DiagnosticsProvider, Finding } from '@absolutejs/doctor';
import { manifestSchema } from '@absolutejs/manifest';
import { Value } from 'typebox/value';
import { lstatSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { DEFAULT_CONCURRENCY, DEFAULT_RUN_WORKER } from './constants';
import {
	absent,
	unknown,
	queuePackage,
	queueCall,
	type Call
} from './queueSource';
import type { manifest } from './manifest';

// Consume the emitted JSON. Importing the runtime manifest would pull in tool handlers.
const metadata = JSON.parse(
	readFileSync(join(import.meta.dir, 'manifest.json'), 'utf8')
) as typeof manifest;
const slot = metadata.slots!.store!;
type Result = Pick<Finding, 'status' | 'detail'>;
function sameQueue(file: string) {
	try {
		return (
			Bun.resolveSync(queuePackage + '/manifest.json', dirname(file)) ===
			join(import.meta.dir, 'manifest.json')
		);
	} catch {
		return false;
	}
}
function checkStore(file: string, store: Call['store']): Result {
	if (store === absent)
		return {
			status: 'fail',
			detail: 'Supply a store implementing ' + slot.contract + '.'
		};
	if (store === unknown)
		return {
			status: 'skip',
			detail: 'Store wiring could not be determined statically.'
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
			const dir = dirname(store.importFile ?? file);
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
	if (
		selected === queuePackage &&
		['createProtectedJobStore', 'createAgencyJobStore'].includes(store.name)
	)
		return {
			status: 'ok',
			detail: 'Protected job store. Verify grants, evidence and journal durability on the host.'
		};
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
		Bun.resolveSync(store.from, dirname(store.importFile ?? file));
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
const provider: DiagnosticsProvider = {
	contract: 1,
	check(ctx) {
		const checks: Finding[] = [];
		const { truncated, skipped, configIssues, presetWarning } = scanCalls(
			ctx.root,
			(code) => code.includes(queuePackage),
			(source, { file, id, label }) => {
				if (
					source.from === queuePackage &&
					sameQueue(source.importFile ?? file)
				) {
					if (source.name === 'createApprovedJobQueue') {
						const required = [
							'tenant',
							'actor',
							'configuration',
							'executor',
							'effects',
							'agency',
							'journal',
							'storage',
							'codec',
							'permit',
							'authorize',
							'verifyReview',
							'receiver',
							'durable'
						];
						const missing = required.filter((k) =>
							[absent, null, false].includes(
								source.literal(k) as typeof absent
							)
						);
						checks.push({
							id: id + '.requests',
							label: label + ' approved requests',
							status: missing.length ? 'fail' : 'skip',
							detail: missing.length
								? 'Missing approved request wiring for ' +
									missing.join(', ') +
									'.'
								: 'Verify the request codec, access policy, and receiver against the primary store.'
						});
						return checks.length < 96;
					}
					if (
						[
							'createProtectedJobStore',
							'createAgencyJobStore',
							'createSyntheticJobJournal',
							'runHandlerOnce'
						].includes(source.name)
					) {
						const removed = source.name === 'runHandlerOnce';
						const synthetic =
							source.name === 'createSyntheticJobJournal' ||
							source.literal('synthetic') === true;
						const missing =
							[
								'createAgencyJobStore',
								'createProtectedJobStore'
							].includes(source.name) &&
							[
								'tenant',
								'jobs',
								'journal',
								...(source.name === 'createAgencyJobStore'
									? [
											'agency',
											'actor',
											'configuration',
											'durable',
											'executor',
											'effects'
										]
									: ['grant']),
								'authorize',
								'lookup',
								'verifyReview'
							].some(
								(k) =>
									source.literal(k) === absent ||
									source.literal(k) === null ||
									source.literal(k) === false
							);
						checks.push({
							id: id + '.protection',
							label: label + ' job protection',
							status:
								removed || missing
									? 'fail'
									: synthetic
										? 'warn'
										: 'skip',
							detail: removed
								? 'runHandlerOnce was removed. Enqueue under a stable business key.'
								: missing
									? source.name === 'createAgencyJobStore'
										? 'Provide the tenant, jobs, journal, durable Agency client, actor, configuration, effects, executor, authorize, lookup and verifyReview.'
										: 'Provide a tenant, jobs, journal, grant, authorize, lookup and verifyReview.'
									: synthetic
										? 'Use synthetic journals only in isolated tests.'
										: 'Verify current grants and receipt lookup under crash recovery.'
						});
						return checks.length < 96;
					}
					if (
						source.name === 'createWakeScheduler' ||
						source.name === 'createSyntheticScheduleStore'
					) {
						checks.push({
							id: id + '.schedule',
							label: label + ' schedule',
							status: 'warn',
							detail: 'Local scheduling only. Use createManagedScheduler with durable storage across replicas.'
						});
						return checks.length < 96;
					}
					if (source.name === 'createManagedScheduler') {
						const missing = [
							'tenant',
							'id',
							'configuration',
							'task',
							'store',
							'authorize',
							'verifyReview',
							...(source.literal('synthetic') === true
								? []
								: ['agency'])
						].some(
							(k) =>
								source.literal(k) === absent ||
								source.literal(k) === null
						);
						const synthetic = source.literal('synthetic') === true;
						checks.push({
							id: id + '.schedule',
							label: label + ' schedule',
							status: missing
								? 'fail'
								: synthetic
									? 'warn'
									: 'skip',
							detail: missing
								? 'Provide tenant, id, configuration, task, store, Agency and live authorization and review callbacks.'
								: synthetic
									? 'Synthetic scheduling is for offline tests only.'
									: 'Verify durable claims, current permission and lookup evidence in a host recovery drill.'
						});
						return checks.length < 96;
					}
				}
				const call = queueCall(source);
				if (!call) return;
				if (
					!sameQueue(source.importFile ?? file) ||
					(typeof call.store !== 'symbol' &&
						call.store.from === queuePackage &&
						!sameQueue(call.store.importFile ?? file))
				) {
					checks.push({
						id: id + '.installation',
						label: label + ' Queue installation',
						status: 'skip',
						detail: 'This call may use a different Queue installation.'
					});
					return checks.length < 96;
				}
				if (checks.length >= 96) return false;
				const retry = source.literal('retrySafe');
				const known =
					typeof call.store !== 'symbol' &&
					[
						'createInMemoryJobStore',
						'createRedisJobStore',
						'createPostgresJobStore',
						'createNeonJobStore'
					].includes(call.store.name);
				const protectedStore =
					typeof call.store !== 'symbol' &&
					[
						'createProtectedJobStore',
						'createAgencyJobStore'
					].includes(call.store.name);
				if (retry !== absent || known) {
					const invalid =
						retry !== unknown &&
						(protectedStore ||
							(retry !== 'read-only' &&
								retry !== 'durable-idempotency'));
					checks.push({
						id: id + '.safety',
						label: label + ' retry safety',
						status: invalid
							? 'fail'
							: retry === unknown
								? 'skip'
								: 'warn',
						detail: invalid
							? 'Use protected storage for writes or explicitly declare retrySafe on a separate read-only or durably idempotent worker.'
							: 'Verify every handler is safe to repeat, including after a lost completion.'
					});
				}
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
			},
			ctx.signal,
			{ followImports: true }
		);
		if (presetWarning && checks.length)
			checks.push({
				id: 'preset',
				label: 'Inherited aliases',
				status: 'warn',
				detail: presetWarning
			});
		if (truncated) {
			checks.push({
				id: 'limit',
				label: 'Queue discovery',
				status: 'warn',
				detail: configIssues
					? 'Check tsconfig.json or jsconfig.json for invalid paths or unsupported extends. Check that inherited JSON presets are installed and exported.'
					: 'Scan incomplete. Run from a smaller project directory.'
			});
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
				detail: 'No supported Queue calls found. Runtime wiring unverified.'
			});
		return checks;
	}
};
export default provider;
