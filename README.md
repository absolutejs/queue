# @absolutejs/queue

A durable, typed background-job queue for [Elysia](https://elysiajs.com) and the
AbsoluteJS ecosystem. Protected workers retain tenant-scoped operation records,
check grants before dispatch and hold uncertain outcomes for review.

## Install

```bash
bun add @absolutejs/queue elysia
```

## Diagnose a Queue setup

With Queue 0.10.5 or later installed directly in your project, run

```sh
bun run absolute doctor --queue
# Standalone Bun
bun add -d @absolutejs/doctor
bun run absolute-doctor --queue --json
```

Queue uses the shared `@absolutejs/doctor/source` scanner to find calls to `queue`,
`createQueueWorker` and `runQueueWorker` imported from this package. Each
finding includes the file and line. For example, `queue({ registry, store,
concurrency: 0 })` fails the settings check. Choose an integer from 1 to
1000 or omit it for the default of 5.

Doctor checks literal settings, simple constants and the selected
factory's published `queue/job-store` contract. Installing an adapter alone
doesn't select it. With `runWorker: false`, check that a separate worker
consumes the same store. A different process cannot drain an in-memory
store. A worker sharing that instance must run in the same process.

These checks describe source code, including calls in inactive branches.
They never import the app, start a worker, claim jobs or connect to a
store. Queue 0.10.7 follows relative imports and explicit re-exports of
settings, stores and Queue functions. From Queue 0.10.8, the shared scanner
also follows exact and wildcard aliases in the nearest tsconfig.json or
jsconfig.json, including local relative extends. Queue 0.10.9 reads installed
JSON presets in `extends`. Verify inherited aliases in Bun. If a module fails
to load, declare the alias in the app config. Dynamic settings and custom stores can
remain unverified. Doctor reports incomplete scans when it reaches 32
calls, 50,000 entries or 32 MiB of source, or skips files over 1 MiB.
It ignores tests, fixtures, hidden paths, symlinks and common build output.
Use `--metadata-only` to skip provider execution.

## Protected jobs in 0.16

Workers require a protected store by default. Use a separate registry and
worker with `retrySafe: 'read-only'` or `retrySafe: 'durable-idempotency'`
only when every handler can run more than once. The second option requires
the receiver to retain an exact request binding across retries. The legacy
stores support this explicit mode. Never opt a mixed registry into it.

```ts
import { createProtectedJobStore, createJobRegistry, defineJobs, queue, t } from '@absolutejs/queue';
import { createPostgresJobJournal } from '@absolutejs/queue-postgres/drizzle';

const jobs = defineJobs({ send: t.Object({ messageId: t.String() }) });
const store = createProtectedJobStore({
  jobs, tenant, journal: createPostgresJobJournal({ query }),
  authorize, grant, lookup, verifyReview
});
const registry = createJobRegistry(jobs).on('send', async ({ messageId }, ctx) => {
  await deliver(messageId, ctx.operation!, ctx.signal);
});
const plugin = queue({ store, registry, leaseMs: 30000, shutdownMs: 5000 });
const id = await store.enqueue({
  kind: 'send', payload: { messageId }, idempotencyKey: businessKey
});
```

Apply protectedJobMigration on the primary database once. Use queue-postgres
0.3.4 with a parameterized query function returning rows. For queue-redis
0.2.2 use createRedisJobJournal({client: adaptIORedis(redis), persistent: true})
with durable writes, no eviction and no key expiry. Stop and reconcile before
using a restored or rolled-back journal. Use createSyntheticJobJournal and
synthetic: true only in tests. Protect the journal at rest. Payloads must be
plain JSON, with the canonical request at most 1 MiB. Keep keys and evidence
references opaque. Grant and claim identifiers are references, never secrets.

- Construct the store for a verified tenant. Supply a stable business key
  unique across all kinds in that tenant. Bind the handler version, account
  and destination in the payload or kind. Keep the original runAt and
  maxAttempts on retries. Conflicts fail even after completion or cancellation.
  Terminal jobs retain replay metadata and drop their payloads.
- authorize(binding, step) checks live caller permission. grant(binding)
  returns a trusted single-use id and expiresAt in epoch milliseconds.
  Check the grant against the exact fingerprint and token on start and renewal.
  Bind these callbacks to Agency when scheduled or delegated. A Queue grant
  does not replace separate spend approval. Honor signal and check permission
  immediately before sensitive calls. Cancellation is cooperative.
- lookup(binding) verifies the exact provider operation independently and
  returns {status: 'confirmed', evidence}, {status: 'no-effect'} or
  {status: 'unknown'}. Never infer success from a void handler result.
  Receipt verification must finish before the current lease expires.
- A started attempt with an uncertain outcome stays in review. Call
  store.listReviews(kind), store.inspect(id) and store.reconcile(id) to
  confirm by lookup without dispatch. For a reviewed decision pass id,
  expected revision, decision ('confirm' or 'no-effect'), workersStopped:
  true, actor, reason and evidence to store.review. verifyReview must verify
  the operator, evidence and actual worker termination. No-effect requires
  independent lookup and a fresh grant before dispatch. It explicitly
  authorizes a new attempt. Never reuse a grant or infer failure from timeout.
- Cancellation before start closes the job. During execution it moves the
  job to review and the next lease check signals the handler. Renewals run
  at roughly one third of the remaining lease, at most one second apart.
  Use synchronized clocks. An expired unstarted claim can be reclaimed up
  to maxAttempts. Shutdown signals active protected handlers and rejects
  after shutdownMs if the worker cannot drain. Inspect the durable journal
  even after a clean shutdown.

### Approved provider requests in 0.16.2

Use Agency 0.9.2 with durable journal and result storage. Install
agencyResultsSql after the Agency migrations and use createPostgresAgencyResults.
Run protectedJobMigration, approvedRequestMigration and jobReceiverMigration
on the primary. Use a transaction runner that rolls back on every error and
whose query(sql, args) returns rows. Each request storage commit must atomically
compare the original record, check the deadline and reserve any new approval ID.

```ts
import { createAgencyWebCryptoCodec } from '@absolutejs/agency'
import {
  createGitHubIssueReceiver, type GitHubIssueOperation
} from '@absolutejs/git/github-app'
import {
  createApprovedJobQueue, createPostgresApprovedRequestStorage,
  createPostgresJobReceiver
} from '@absolutejs/queue'

const storage = createPostgresApprovedRequestStorage({ transaction })
const references = createPostgresJobReceiver({ tenant, transaction })
const codec = createAgencyWebCryptoCodec({ activeKeyId, keys })
const issues = createApprovedJobQueue<GitHubIssueOperation>({
  tenant, actor, configuration, executor, effects, agency, journal,
  durable: true, storage, codec, authorize, verifyReview, permit,
  receiver: request => createGitHubIssueReceiver({ request, lease, references })
})
const id = await issues.enqueue(businessKey, approvedIssue, { id: approvalId, expiresAt })
const worker = issues.worker({ shutdownMs: 5000 })
worker.start()
```

Use Git 0.32.2 or newer. The host supplies identity, a durable Agency client
for that tenant, a scoped installation lease per HTTP call and an immutable
configuration identifying the provider account and route. Set the Agency
lease TTL to cover execution and receipt lookup. Keep authorization current
throughout. authorize covers Queue operations and verifyReview checks
independent evidence, operator authority and that old workers stopped.

permit must independently approve the exact tenant, authority, reference,
digest, ticket and expiry. It receives the complete request for approve.
Check the verified actor, approved provider account, exact destination,
content and host policy. This callback can run repeatedly. Authorize prepare,
dispatch, reconcile, inspect, rotate, revoke and close separately. Never
consume a write approval for a read. Only use trusted receivers that call
request(operation, 'dispatch') once immediately before a write, compare
against the prepared input, honor cancellation and never retry a write.
Post-dispatch revocation cannot recall an external request already sent.

The stable business key is hashed. Use high-entropy non-secret keys. Only
an opaque reference and request digest enter the queued payload. Approval
IDs and audit fields are non-secret references. Never log provider content.
An interrupted enqueue can be resumed with the identical key, request and
unexpired approval. Reuse of an approval for another request is rejected.

Use issues.inspect(businessKey) to obtain the request revision. Supply
{expected, actor, reason, evidence} to rotate, revoke or close with that key.
Rotate under a key ring containing both old and new keys. The replacement
ciphertext is opened and checked before its revision-checked write. Keep
previous keys until all live records and required backups are accounted for.
A managed codec can implement seal(context, value) and open(context, sealed)
with authenticated context and independent key management.

Revocation or expiry blocks dispatch. Review an ambiguous outcome under
separate read permission. For a lost GitHub POST, independently identify
the exact issue and save the verified ID:number using references.remember
and the operation from inspect. Never infer no effect from a missing issue.
Use issues.review with the job revision from inspectJob(id). A verified
no-effect decision cancels the job unless the review also carries a fresh
replacement approval {id, expiresAt} for the identical input. Agency
requires renewed approval after an uncertain started action. Preserve the
original decision when resuming a partially committed review.

After verified completion, cancellation before dispatch or reviewed no
effect, close removes the primary ciphertext and keeps replay and audit
records. Backups and database retention remain host-managed. Use Doctor
0.93 with a fresh issues.recoveryReport(id). Reviewed erasure is historical.
Leave existing in-flight jobs under their original authority. Drain and
review old queues before cutover. Never start another delivery to migrate
a past or ambiguous attempt.

### Custom Agency handlers

Use createAgencyJobStore with your own jobs and registry for handlers that
do not need managed provider request storage. Use dedicated kinds or journals
per actor and configuration. Supply authorize, verifyReview and independent
lookup. The action name is queue.<kind>. Its business key is queue:<job ID>.

For an effect entirely inside PostgreSQL, run jobReceiverMigration and
createPostgresJobReceiver({tenant, transaction}) on the primary database.
Pass a transaction function that commits only after its callback succeeds.
The transaction client exposes query(sql, args) returning rows. Invoke
receiver.apply(operation, evidence, async tx => { ... }) using only that tx
for the business mutation. Supply receiver.lookup to the job store. A
reference saved with receiver.remember is never proof of a database effect.
Store only non-secret references.

If the provider acted and Agency is pending, call store.review with verified
proof after stopping the worker. The same decision can resume after an
interrupted Queue commit. Once Agency has a receipt, store.reconcile can
verify and finish without another dispatch. A no-effect review must be
supported by independent evidence and a new Agency approval after a started
attempt. Keep uncertain work on the original authority. Only verified
unstarted work is eligible for offline adoption into this mode. Use Doctor
0.92 or later to check a fresh recoveryReport, which reads both records.

### Offline migration

Stop producers, workers and reapers. Freeze every old table, Redis namespace
and backup. Inventory pending, claimed, dead, completed and canceled rows
against independent receipts. Require explicit verified tenant and key mapping
for every legacy ID and check for collisions across queues before import.
Call store.adopt(input, {legacyId, disposition, actor, reason, evidence,
workersStopped: true}) with the exact original request. Choose pending only
for verified unstarted work, uncertain for ambiguous or canceled work, and
confirmed only with verified success. The host must check that mapping and
evidence in verifyReview. Retain unverifiable data offline and block those
keys. Use a new key namespace when history is missing. Compare every imported
ID and phase before enabling producers. Never run old workers on the new data.

runHandlerOnce was removed. For a manual job enqueue the exact request and
call worker.runOnce() on a dedicated worker. For local handler unit tests use
the registry in isolation. For recurring work use managed schedules, passing
the occurrence key and exact input through the job handoff. Record completion
only when the underlying operation is verified.

Use Doctor 0.91 or newer with --queue. Pass a fresh store.recoveryReport(id)
as local --evidence for review without disclosing a job identity or payload.

### Waking idle-killed tenants (`createWakeScheduler`)

On a PaaS, tenant processes get idle-killed — and with them dies every
in-process timer. A customer cron that triggers every 6 hours won't fire if
the tenant has been asleep for 5 of them. The fix is architectural: the
**control plane** (which is never idle-killed) owns the schedule and pokes
the tenant awake; the tenant's own queue worker then does the actual work.

`createWakeScheduler` is that control-plane side: a local scheduler that
fires per-tenant schedules (`every` interval or 5-field UTC cron) and calls
a caller-supplied `wake` action — an HTTP poke, `runtime.ensure(tenant)`,
whatever brings the tenant up.

```ts
import { createWakeScheduler, httpWake } from '@absolutejs/queue';

// Runs on the CONTROL PLANE (always-on), not in tenant processes.
const wakeScheduler = createWakeScheduler({
	entries: [
		// Exactly one of `every` (ms) or `cron` (5-field, UTC) per entry.
		{
			every: 6 * 60 * 60 * 1000,
			id: 'acme-digest',
			tenant: 'acme',
			url: 'https://acme.internal/wake'
		},
		{ cron: '0 8 * * 1', id: 'globex-report', tenant: 'globex' }
	],
	// The wake is the single seam. httpWake() POSTs entry.url, treats
	// non-2xx as an error and gives up after 10 s (`httpWake(fetch, { timeoutMs })`)...
	wake: httpWake(),
	onError: (error, entry) => console.error(entry?.id, error)
});
wakeScheduler.start();
```

Pairing with [`@absolutejs/runtime`](https://github.com/absolutejs/runtime),
the wake IS the process resurrection — `ensure` boots the tenant if it's
down, and the tenant's queue worker picks up its due jobs on startup:

```ts
const wakeScheduler = createWakeScheduler({
	entries: tenantSchedules,
	wake: async (entry) => {
		await runtime.ensure(entry.tenant);
	}
});
```

What the scheduler guarantees:

- **Best-effort snapshots** — restore retains the first interval anchor and
  pending jitter in new snapshots. Old snapshots lack complete timing history.
  Only one process should own a local schedule. `catchUp: 'skip'` (default) drops firings missed during
  downtime and resumes the cadence; `catchUp: 'once'` fires a single
  compensating wake. Either way `metrics().missedSkipped` counts them.
- **Error isolation** — wakes fire concurrently; one tenant's failing wake
  hits `onError` + the `errors` counter and never blocks the rest. A failed
  wake waits for its next slot (a wake is a poke, not a job — no backoff
  ladder).
- **No double-fire** — a cron entry fires at most once per matching minute;
  overlapping ticks are skipped and counted, never run twice.
- **Operator surface** — `add` / `remove` / `enable` / `disable` / `list`,
  `metrics()` (`entries`, `enabled`, `firings`, `errors`, `missedSkipped`,
  `skippedTicks`, `lastTickMs`, `byTenant`), and `drain()` symmetric with
  `worker.drain()`. `tick()` is exposed for tests with an injected `now`;
  `jitterMs` spreads same-cadence fleets via an injectable `random`.
- **Tracing** — with a `tracerProvider`, every firing is a `queue.wake`
  span carrying `abs.tenant` + `abs.wake.id`, matching `queue.runJob`.

The in-repo cron parser is deliberately minimal: 5 fields
(`minute hour day-of-month month day-of-week`), `*`, numbers, comma lists,
ranges, `/n` steps on `*` or a range, day-of-week `0-7` (both `0` and `7`
are Sunday), standard either-day-field-matches semantics, **UTC only**. No
names (`MON`), no `L`/`W`/`#`, no seconds, no macros — if you need those,
run a real cron and call `wake` yourself.

## License

BSL-1.1 — see [LICENSE](./LICENSE). Converts to Apache 2.0 on the Change Date per the license terms.

### Claim ownership and expired workers in explicit retry-safe mode

Stores can expose `completeClaim(id, claimToken)` and
`failClaim(id, claimToken, options)`, returning `false` when that attempt no
longer owns the claimed job. The worker uses these methods automatically when
both are present, and the in-memory store supplies a fresh token for every claim.
Use `requireClaimFencing: true` for durable processing that must refuse a legacy
store without atomic claim checks. `JobContext.claimToken` lets handlers fence
application checkpoint/result writes against the same attempt.

This protects queue state. It does not undo external effects or stop a handler
that ignores cancellation. Handlers must honor `signal` and use application
ownership/attempt checks or durable effect receipts for their own writes.

Expired claims consume one attempt when reaped. Reaching `maxAttempts` moves the
job to `dead` with a lease-expiry error instead of retrying it indefinitely.

### Workers with different job handlers

Workers now pass their registered handler kinds to `claimDue`. Stores advertising
`supportsKindFiltering: true` must apply that filter atomically **before** the
claim limit; `kinds: []` claims nothing. The in-memory store supports this, and
queue-postgres 0.1.7 additionally limits claims to its job definition. Enable
`requireKindFiltering: true` to reject an adapter that ignores this contract.
Custom adapters must implement the filter before advertising support.

Upgrade every worker sharing a queue before introducing new job kinds. An old
worker can still consume jobs it does not recognize until it is upgraded or
stopped; upgrading a producer alone cannot change that older process.

### Deployment drain

Call `worker.drain()` before retiring a process. It stops new claims while existing claims and handlers finish. Wait until both `worker.metrics().active` and `worker.metrics().claiming` are zero before terminating the process. `worker.stop()` waits for pending polls, database claims, and handlers itself. If deployment rolls back, `worker.resume()` permits claims again. Pending claims reserve concurrency so overlapping polls cannot overfill the worker.

## Runtime diagnostics

Call `worker.diagnostics()` or, inside an Elysia handler, `queue.diagnostics()` from the request context and save the result with `await Bun.write("queue.json", JSON.stringify(report))`. Run `absolute-doctor --queue --evidence queue.json` within one minute. Active age starts at the polling timestamp used for the lease. Reaps, rejected claim tokens, retries, dead letters and tick errors accumulate over this worker’s lifetime. A later successful tick indicates polling resumed. It cannot establish whether a particular job finished or whether other workers are serving the store.

Doctor 0.20 or later reads a local, operator-supplied snapshot. Capture it in the running process. It omits task names, payloads and error messages. Keep the file private.

## Health checks for status pages

`@absolutejs/queue/health` gives [`@absolutejs/health`](https://www.npmjs.com/package/@absolutejs/health)
described checks. A status page reads them from `/readyz/describe`.

```ts
import { createHealthChecker, healthPlugin } from '@absolutejs/health';
import { createQueueHealthChecks } from '@absolutejs/queue/health';

const checks = createQueueHealthChecks({ worker, store });
app.use(healthPlugin(createHealthChecker({ checks })));
```

With the `queue` plugin, pass the decorator: `createQueueHealthChecks({ worker: queue, store: queue.store })`.

| Check            | Fails when                                                                                        |
| ---------------- | ------------------------------------------------------------------------------------------------- |
| `queue_backlog`  | the oldest due job has waited 30 minutes (warns at 5)                                             |
| `queue_worker`   | the poll loop stopped, a store call hung, or 3 polls failed in a row                              |
| `queue_lease`    | a job ran past its lease and may run twice (warns at 80%)                                         |
| `queue_failures` | half the runs in 5 minutes failed; warns at 10%, and on dead letters, lost claims or reaped jobs  |
| `queue_store`    | the job store refuses the app's credentials or has no tables (at once), or fails 3 times in a row |
| `queue_wakes`    | a wake fails or times out 3 times in a row                                                        |

An empty queue passes. `queue_backlog` needs a store with `oldestDue`
(the in-memory store has it). It is seen by the team by default; pass
`audience: "public"` and a `title` when people wait on these jobs. A worker that
does not run jobs in this process (`runWorker: false`) or runs them on demand
passes `queue_worker`. Every threshold is an option.

The worker and the plugin record every store call (enqueue, claim, complete,
fail, reap and the health reads), and the wake scheduler records every wake.
`queue_store` and `queue_wakes` judge each part by itself. Refused credentials
or missing tables fail at once. Anything else fails after three in a row, or
when half of at least five calls in the last 15 minutes failed. Change this with
`log: { windowMs, failAfter, exclude }`. A store adapter that knows what kind of
failure an error is sets `queueFailure: "invalid"` (or another kind) on it.

Health messages say only what kind of failure it was, such as "the store can't
be reached". They never include the error's text, which can carry a database
host or (from an ORM) a job's values. `worker.metrics().lastPollErrorKind`
holds the kind.

### Reviewing manual triggers

Use `runSimulationDryRun(transaction, simulate)` with a transaction adapter that
rolls back on rejection and rethrows the original error. Write only through the
supplied transaction. Wrap sends, provider calls, billing and enqueue operations
in the provided `effect(async () => ...)` function. During a dry run it returns
undefined without invoking the callback. Report planned effects separately.
The helper cannot sandbox arbitrary code, detached tasks or global connections.

For live runs, create a server-side `createSimulationRunner({ store, allowed })`.
Resolve the operator, action, target and a revision covering all inputs from
trusted state. Call `review(binding)` after presenting a preview, then
`live(id, freshlyResolvedBinding, execute)` only after explicit confirmation.
Store immutable tickets and atomically claim each once, checking expiration in
the store. Record the start before dispatch, and retain a failed or interrupted
claim for review. A ticket expires in two minutes by default. Validate the
selected target again when writing. Permissions, safe test accounts, job payload
validation and external service isolation remain application responsibilities.

## Worker failure reporting

The optional third argument of `onError(error, job, outcome)` reports the failure transition accepted by the store. Use `outcome.status` to distinguish `dead` from `retrying`. Both include the one-based `attempt`, and retries include `retryAt` in Unix milliseconds. The job is the original claim. Infrastructure errors may have no outcome. A rejected claim cannot report a successful transition. Lease recovery happens separately from handler failure reporting.

### Compute 0.13 handlers

When using a bound Compute task, keep structured results below the pool's
maxReplyBytes (4 MiB by default). Queue's result callback runs only after
successful delivery. An oversized result can still follow a successful
external write. Make the task idempotent or reconcile before retrying.
Prefer returning a small reference to stored data for large reports.

Use @absolutejs/queue-postgres 0.3.1 or @absolutejs/queue-redis 0.1.1
with Queue 0.13. Wrap ioredis clients with adaptIORedis. Drain older
producers before relying on the new atomic Redis enqueue behavior.

### Managed schedules in 0.15

For work shared across replicas apply `scheduleMigration` and supply
`createPostgresScheduleStore({query})` with primary reads. Each commit compares
the revision and records its audit decision in one statement. Alternative
ScheduleStore implementations must guarantee the same atomicity. Protect the
tables and backups. Use opaque identifiers, binding strings and evidence
references only. Memory requires explicit synthetic mode at both layers.

```ts
const scheduler = createManagedScheduler({
  tenant, id, configuration, store, authorize, verifyReview, task,
  agency: { tenant, client, actor, executor, effects, durable: true }
});
await scheduler.review({
  action: 'configure', expected: 0, actor, evidence, workersStopped: true,
  baseline: verifiedThrough,
  definition: { configuration, enabled: true, every: 60000, ttlMs: 30000 }
});
const supervisor = startScheduleSupervisor({
  scheduler, intervalMs: 1000, shutdownMs: 5000, tickTimeoutMs: 30000, report, signal
});
// At shutdown
const { drained, unresolved } = await supervisor.stop();
```

Configure once per tenant and schedule. Drive tick periodically from one or
more hosts. Use synchronized clocks and a cadence shorter than the TTL.
Treat revision conflicts as a reason to reread. Do not repeat a handler
outside the scheduler. The schedule uses milliseconds or five-field UTC
cron (TTL at most seven days for cron). Latest coalesces to the most recent
unexpired slot. Explicit catchUp skip drops missed intervals or past minutes.

Before migration stop legacy workers, verify the last accepted occurrence and
resolve possible in-flight effects independently. Never infer completion from
lastFiredAt. Omit baseline only to start a new cadence from now. Verify the
operator, previous revision, stopped workers and evidence through verifyReview.
Use configure with expected revision to edit, disable or re-enable. Advance the
configuration identifier for changed handlers or targets. Disabled time is
ignored. Cancel targets an exact occurrence key. Edits and cancellation retain
uncertain work. Active handlers must honor signal, await authorize before
effects and enforce their own deadlines. A remote cancellation is observed on
the next check or one-second monitor poll, subject to store availability.

Task prepare is read-only and returns a stable non-secret input. Execute must
await verified completion. Lookup verifies that exact key and input, returning
complete, no-effect or unknown. A retry can request another Agency lease after no-effect proof
or when the original and current receiver guarantee durable idempotency on
the exact occurrence. A crashed started attempt is never taken over. Stop
workers and review with confirm or no-effect, expected revision, key,
workersStopped, actor and evidence. No-effect review closes the occurrence.
Authorize any replacement separately. Never use timeouts as proof of no effect.

### Migrating to 0.15

Stop old writers before upgrading. Keep your PostgreSQL tables. Resolve old
pending attempts against independent evidence first. An unbound 0.14 row
returns `review` until you submit a reviewed configure with the current
revision and `workersStopped: true`. This starts a new cadence. Never run old
binaries against the adopted rows. For a new store, inspect
`inventorySchedules({ tenant, wake: snapshot, sync: engine.listSchedules(), rag: schedules })`.
Split multi-source RAG work into one ID per source. Resolve invalid patterns
and collisions. Review timezone, jitter, startup triggers and delivery history.
Pass an entry to `adoptSchedule({scheduler, entry, configuration, ttlMs, baseline,
workersStopped: true, actor, evidence, catchUp: 'latest', review})`.
Verify the baseline and issue disposition independently. Only the initial
revision can be adopted this way. Never copy legacy callbacks or URLs.

Use a tenant-bound @absolutejs/agency 0.9 client backed by a durable journal
and protected results. Setting durable is a host assertion. Use a dedicated
service actor with explicit scopes and effects. Its policy must check the
authenticated tenant against the occurrence input, resource and action, and
supply a current policy revision. Configure live authorization for inspection
as well as dispatch. The optional createSchedulePolicy helper binds an
@absolutejs/policy engine to a tenant, policyId and live digest callback.
Keep the actor, executor, effects and configuration stable across replicas.
Synthetic exemption requires both synthetic mode and a non-durable store.

The supervisor starts immediately, waits between completed ticks and signals
overdue work. An uncooperative task retains its slot. Alert on timeout, error,
review or unresolved shutdown. A drained supervisor can still have unresolved
durable work. Stop external queue workers separately. Lookup requires both a
successful Agency receipt and the matching task checkpoint. Agency refuses
to replay uncertain work, even for an idempotent receiver. Review the Agency
attempt first, then reconcile Queue. A confirmed completion must still have
checkpoint evidence. A denied action needs approval or reviewed closure.
Keep Agency inspection history accessible for the schedule actor.

For queued RAG pass a direct createManagedRAGTask **without** its legacy
handoff. Set Queue's enqueue(job, signal) to durably accept the exact job
under job.key. In the consumer call scheduler.processJob(job, signal).
Authorization for queue.schedule.enqueue covers only enqueue. A worker must
observe its receipt before requesting queue.schedule.execute. Defer early
arrivals until enqueue is verified. Never call the connector directly.
The next tick checks the original source revision and completion receipt
through task.lookup. For Sync supply createManagedSyncTask with an authoritative
lookup. Use the updated Redis 0.2.2 or PostgreSQL 0.3.4 job adapters.
