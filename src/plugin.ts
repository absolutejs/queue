import { DEFAULT_RUN_WORKER } from './constants';
import { Elysia } from 'elysia';
import { createQueueWorker } from './worker';
import type {
	BackoffStrategy,
	JobId,
	JobMap,
	JobRegistry,
	JobStore,
	QueueWorkerDiagnostics,
	QueueWorkerMetrics
} from './types';
import { watchQueueCalls } from './healthLog';

export type QueueEnqueueOptions = {
	idempotencyKey?: string;
	maxAttempts?: number;
	runAt?: number;
};

export type QueueDecorator<Jobs extends JobMap> = {
	diagnostics: () => QueueWorkerDiagnostics;
	/** The worker's operator snapshot (see `QueueWorker.metrics`). Added in 0.11.0. */
	metrics: () => QueueWorkerMetrics;
	enqueue: <Kind extends keyof Jobs>(
		kind: Kind,
		payload: Jobs[Kind],
		options?: QueueEnqueueOptions
	) => Promise<JobId>;
	store: JobStore<Jobs>;
};

export type QueuePluginOptions<Jobs extends JobMap> = {
	retrySafe?: 'read-only' | 'durable-idempotency';
	shutdownMs?: number;
	leaseMs?: number;
	handlerTimeoutMs?: number;
	backoff?: BackoffStrategy;
	concurrency?: number;
	registry: JobRegistry<Jobs>;
	runWorker?: boolean;
	store: JobStore<Jobs>;
};

export const queue = <Jobs extends JobMap>({
	backoff,
	concurrency,
	registry,
	runWorker = DEFAULT_RUN_WORKER,
	retrySafe,
	shutdownMs,
	leaseMs,
	handlerTimeoutMs,
	store: givenStore
}: QueuePluginOptions<Jobs>) => {
	// Enqueues are recorded for `queue_store` too.
	const store = watchQueueCalls('store', givenStore);
	const worker = createQueueWorker({
		retrySafe,
		shutdownMs,
		leaseMs,
		handlerTimeoutMs,
		backoff,
		concurrency,
		registry,
		store
	});

	const decorator: QueueDecorator<Jobs> = {
		diagnostics: () =>
			runWorker
				? worker.diagnostics()
				: { ...worker.diagnostics(), mode: 'disabled' },
		metrics: () => worker.metrics(),
		enqueue: (kind, payload, options) =>
			store.enqueue({
				idempotencyKey: options?.idempotencyKey,
				kind,
				maxAttempts: options?.maxAttempts,
				payload,
				runAt: options?.runAt
			}),
		store
	};

	/* The worker follows the server's own start and stop: Elysia
	 * 2.0.0-rc.0 removed the setup/cleanup lifecycle it ran on. */
	return new Elysia({ name: '@absolutejs/queue' })
		.decorate('queue', decorator)
		.onStart(() => {
			if (runWorker) worker.start();
		})
		.onStop(async () => {
			if (runWorker) await worker.stop();
		});
};
