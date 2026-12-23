import type { JobBinding } from './protected';
import type { JobId } from './types';
export type ProtectedAttempts = {
	durable: boolean;
	dispatch?: (
		scope: JobBinding,
		signal: AbortSignal,
		invoke: (b: JobBinding) => Promise<void>
	) => Promise<void>;
	start: (
		id: JobId,
		token: string,
		lease: number
	) => Promise<{ scope: JobBinding; until: number }>;
	renew: (id: JobId, token: string, lease: number) => Promise<number>;
	hold: (id: JobId, token: string) => Promise<void>;
	confirm: (id: JobId, token: string) => Promise<void>;
};
export async function executeProtected(
	a: ProtectedAttempts,
	id: JobId,
	token: string,
	lease: number,
	timeout: number | undefined,
	controller: AbortController,
	invoke: (scope: JobBinding) => Promise<void>
) {
	const { signal } = controller;
	let alarm: ReturnType<typeof setTimeout> | undefined,
		pulse: ReturnType<typeof setTimeout> | undefined,
		limit: ReturnType<typeof setTimeout> | undefined;
	let renewing: Promise<void> | undefined,
		finishing = false;
	const stop = () => controller.abort();
	const abort = Promise.withResolvers<never>();
	const reject = () => abort.reject(Error('Protected attempt interrupted'));
	function arm(until: number) {
		clearTimeout(alarm);
		const left = until - Date.now();
		if (left <= 0) {
			stop();
			return;
		}
		alarm = setTimeout(stop, left);
		if (finishing || signal.aborted) return;
		pulse = setTimeout(
			() => {
				if (finishing || signal.aborted) return;
				renewing = a.renew(id, token, lease).then((next) => {
					if (!signal.aborted) arm(next);
				}, stop);
			},
			Math.min(1000, Math.max(1, Math.floor(left / 3)))
		);
	}
	try {
		signal.throwIfAborted();
		signal.addEventListener('abort', reject, { once: true });
		alarm = setTimeout(stop, lease);
		const { scope, until } = await Promise.race([
			a.start(id, token, lease),
			abort.promise
		]);
		arm(until);
		// Recheck after the durable start, even if a delayed commit acknowledged
		// after cancellation or revocation. Do not race the renewal loop.
		clearTimeout(pulse);
		signal.throwIfAborted();
		arm(await Promise.race([a.renew(id, token, lease), abort.promise]));
		signal.throwIfAborted();
		if (timeout !== undefined) limit = setTimeout(stop, timeout);
		await Promise.race([
			a.dispatch ? a.dispatch(scope, signal, invoke) : invoke(scope),
			abort.promise
		]);
		finishing = true;
		clearTimeout(pulse);
		if (renewing) await Promise.race([renewing, abort.promise]);
		signal.throwIfAborted();
		await Promise.race([a.confirm(id, token), abort.promise]);
		return true;
	} catch {
		stop();
		// Losing this write is safe. A started lease can only expire into review.
		await a.hold(id, token).catch(() => {});
		return false;
	} finally {
		finishing = true;
		signal.removeEventListener('abort', reject);
		clearTimeout(pulse);
		clearTimeout(alarm);
		clearTimeout(limit);
	}
}
