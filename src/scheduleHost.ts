import type {
	createManagedScheduler,
	ManagedSchedule
} from './managedScheduler';
import type { WakeSchedulerSnapshot } from './types';
import { parseCronExpression } from './cron';
type Scheduler = ReturnType<typeof createManagedScheduler>;
type Outcome = Awaited<ReturnType<Scheduler['tick']>> | 'error' | 'timeout';
const valid = (v: number) =>
	Number.isSafeInteger(v) && v > 0 && v <= 2147483647;
/** Single-use. A timed out tick retains ownership until it actually exits. */
export function startScheduleSupervisor(options: {
	scheduler: Scheduler;
	intervalMs: number;
	shutdownMs: number;
	tickTimeoutMs: number;
	signal?: AbortSignal;
	report?: (status: Outcome) => void | Promise<void>;
}) {
	const { scheduler, intervalMs, shutdownMs, tickTimeoutMs, signal, report } =
		options;
	if (
		![intervalMs, shutdownMs, tickTimeoutMs].every(valid) ||
		typeof scheduler?.tick !== 'function'
	)
		throw Error('Invalid supervisor');
	let stopped = false,
		timer: ReturnType<typeof setTimeout> | undefined,
		current: AbortController | undefined,
		running: Promise<void> | undefined,
		latest: Outcome | undefined;
	let closing: Promise<{ drained: boolean; unresolved: boolean }> | undefined;
	const notify = async (status: Outcome) => {
		latest = status;
		try {
			await report?.(status);
		} catch {
			/* Observability cannot decide delivery. */
		}
	};
	async function cycle() {
		if (stopped) return;
		const controller = new AbortController();
		current = controller;
		let timeout = false;
		const alarm = setTimeout(() => {
			timeout = true;
			controller.abort();
			void notify('timeout');
		}, tickTimeoutMs);
		try {
			const result = await scheduler.tick(controller.signal);
			clearTimeout(alarm);
			await notify(result);
		} catch {
			if (!timeout) await notify('error');
		} finally {
			clearTimeout(alarm);
			current = undefined;
			if (!stopped) timer = setTimeout(launch, intervalMs);
		}
	}
	function launch() {
		running = Promise.resolve().then(cycle);
	}
	const shutdown = async () => {
		stopped = true;
		clearTimeout(timer);
		signal?.removeEventListener('abort', abort);
		current?.abort();
		let deadline: ReturnType<typeof setTimeout> | undefined;
		try {
			return await Promise.race([
				(async () => {
					await running;
					try {
						const row = await scheduler.read();
						return {
							drained: true,
							unresolved: !row || !!row.pending
						};
					} catch {
						return { drained: true, unresolved: true };
					}
				})(),
				new Promise<{ drained: boolean; unresolved: boolean }>(
					(resolve) => {
						deadline = setTimeout(
							() => resolve({ drained: false, unresolved: true }),
							shutdownMs
						);
					}
				)
			]);
		} finally {
			clearTimeout(deadline);
		}
	};
	function stop() {
		return (closing ??= shutdown());
	}
	function abort() {
		void stop();
	}
	if (signal?.aborted) abort();
	else {
		signal?.addEventListener('abort', abort, { once: true });
		launch();
	}
	return Object.freeze({
		stop,
		status: () => ({ stopped, active: !!current, latest })
	});
}
type Legacy = {
	tenant: string;
	wake?: WakeSchedulerSnapshot;
	sync?: readonly { name: string; pattern: string }[];
	rag?: readonly {
		id: string;
		intervalMs: number;
		runImmediately?: boolean;
		sourceIds?: readonly string[];
	}[];
};
type Entry = {
	tenant: string;
	id: string;
	source: 'wake' | 'sync' | 'rag';
	enabled: boolean;
	every?: number;
	cron?: string;
	issues: string[];
};
const identifier = (x: string) =>
	typeof x === 'string' &&
	!!x.trim() &&
	x.trim() === x &&
	x.length <= 512 &&
	!x.includes('\0');
/** Never copy callbacks, URLs or unverified watermarks. */
export function inventorySchedules({
	tenant,
	wake,
	sync = [],
	rag = []
}: Legacy) {
	if (!identifier(tenant)) throw Error('Invalid tenant');
	const rows: Entry[] = [];
	for (const { entry: e, armedAt, lastFiredAt } of wake?.entries ?? []) {
		if (e.tenant !== tenant) throw Error('Wrong snapshot tenant');
		const issues: string[] = [];
		if (armedAt !== undefined || lastFiredAt !== undefined)
			issues.push('unverified-delivery');
		if (e.jitterMs) issues.push('jitter');
		rows.push({
			tenant,
			id: e.id,
			source: 'wake',
			enabled: e.enabled === undefined ? true : e.enabled,
			every: e.every,
			cron: e.cron,
			issues
		});
	}
	for (const s of sync)
		rows.push({
			tenant,
			id: s.name,
			source: 'sync',
			enabled: true,
			cron: s.pattern,
			issues: ['verify-timezone']
		});
	for (const r of rag)
		rows.push({
			tenant,
			id: r.id,
			source: 'rag',
			enabled: true,
			every: r.intervalMs,
			issues: [
				...(r.runImmediately ? ['startup-trigger'] : []),
				...(r.sourceIds?.length === 1 ? [] : ['split-sources'])
			]
		});
	const seen = new Map<string, Entry>();
	for (const r of rows) {
		const prior = seen.get(r.id);
		if (prior) {
			prior.issues.push('duplicate');
			r.issues.push('duplicate');
		}
		seen.set(r.id, r);
		if (!identifier(r.id) || typeof r.enabled !== 'boolean')
			r.issues.push('invalid');
		if (r.every !== undefined) {
			if (
				r.cron !== undefined ||
				!Number.isSafeInteger(r.every) ||
				r.every <= 0
			)
				r.issues.push('invalid');
		} else
			try {
				if (!r.cron || !identifier(r.cron)) throw Error();
				parseCronExpression(r.cron);
			} catch {
				r.issues.push('invalid');
			}
	}
	return rows;
}
export async function adoptSchedule(options: {
	scheduler: Scheduler;
	entry: Entry;
	configuration: string;
	ttlMs: number;
	baseline: number;
	workersStopped: true;
	actor: string;
	evidence: string;
	catchUp: 'latest' | 'skip';
	review: (entry: Entry) => Promise<boolean>;
}) {
	const {
		scheduler,
		configuration,
		ttlMs,
		baseline,
		workersStopped,
		actor,
		evidence,
		catchUp,
		review
	} = options;
	const e = structuredClone(options.entry);
	if (
		workersStopped !== true ||
		!Number.isSafeInteger(baseline) ||
		scheduler.identity.id !== e.id ||
		scheduler.identity.tenant !== e.tenant ||
		e.issues.some((x) =>
			['invalid', 'duplicate', 'split-sources'].includes(x)
		) ||
		(await review(structuredClone(e))) !== true
	)
		throw Error('Schedule cutover refused');
	const definition: ManagedSchedule = {
		configuration,
		ttlMs,
		enabled: e.enabled,
		catchUp,
		...(e.every === undefined ? { cron: e.cron! } : { every: e.every })
	};
	return scheduler.review({
		action: 'configure',
		expected: 0,
		definition,
		workersStopped,
		baseline,
		actor,
		evidence
	});
}
