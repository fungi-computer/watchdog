# Watchdog (`@fungi.computer/watchdog`)

Watchdog is a small durable job engine. You hand it jobs, it stores them in your
SQLite database, and if the process dies mid-job it recovers the work.

```mermaid
flowchart LR
  Host[Your host] -->|enqueue| Watchdog
  Watchdog --> Db[(Your SQLite)]
  Tick[tick] -->|claims one ready job| Watchdog
  Watchdog -->|runs| Exec[Your executor]
  Exec -->|one terminal outcome| Watchdog
  Watchdog -->|after a crash, asks| Probe[Your liveness probe]
```

## Quick start

Install it:

```sh
npm install @fungi.computer/watchdog
```

This runs one job through an in-memory `node:sqlite` database. The `owner`
object is the whole host contract for the SQLite entrypoint: run a statement,
and run a synchronous transaction.

```ts
import { DatabaseSync } from "node:sqlite";
import { fromNodeSqlite } from "@fungi.computer/watchdog/node-sqlite";
import { Watchdog } from "@fungi.computer/watchdog";

const database = new DatabaseSync(":memory:");
const owner = fromNodeSqlite(database);

const watchdog = await Watchdog.make({
  owner,
  execute: async (job, signal) => {
    if (signal.aborted) return { kind: "cancelled" };
    console.log(`sending ${job.jobId}`, job.payload);
    return { kind: "completed" };
  },
  // This process owns every claim, so a running job is alive while it runs.
  isAlive: async () => true,
  // Arm your real timer or alarm here. Ticking by hand is enough for a demo.
  wake: { recompute: async () => {} },
});

await watchdog.ingest({
  jobId: "welcome-email-1",
  queue: "email",
  lane: "default",
  priority: 0,
  payload: { to: "ada@example.com" },
  state: "queued",
});

const tick = await watchdog.tick();
console.log(tick.status); // "settled"

const read = await watchdog.read("welcome-email-1");
if (read.status === "found" && read.job.state === "settled")
  console.log(read.job.outcome); // "completed"

database.close();
```

Run `tick()` again and it returns `{ status: "no_ready" }`. Ingest the same job
again and it returns `{ status: "duplicate" }`.

In a Durable Object, `ctx.storage` is already the SQLite owner.

## Common tasks

### Run one job

The Quick start runs a job through in-memory `node:sqlite`.

### Schedule work and track delivery

See
[Scheduled work and delivery attempts](#scheduled-work-and-delivery-attempts).

### Use D1 or PostgreSQL

See [Shared D1 and PostgreSQL storage](#shared-d1-and-postgresql-storage).

### Understand recovery

See [Core concepts](#core-concepts).

## Reference

### Overview

Watchdog is a small durable job engine. You hand it jobs, it stores them in your
SQLite database, and each `tick()` claims one ready job, runs your executor and
records exactly one terminal outcome. If the process dies mid-job, the next tick
asks your liveness probe what happened and recovers the work.

```sh
npm install @fungi.computer/watchdog
```

Then run the quick start below: one short file, in-memory `node:sqlite` on Node
24, no other setup.

Watchdog never looks inside a job. The payload, queue name and lane are opaque
values you choose. Your code decides what a job means and how to run it.
Watchdog owns the lifecycle: queued, running, completing, settled. Claims, claim
tokens and the SQL that moves rows between states stay private to the package.

Use it when you need work to survive a restart, run once per claim, and settle
with an honest outcome, without writing your own state machine. It runs on any
synchronous SQLite owner, such as a Cloudflare Durable Object's storage or
`node:sqlite`, and on shared D1 or PostgreSQL databases.

## Requirements and entrypoints

Watchdog is ESM-only. The SQLite entrypoint runs anywhere you have a synchronous
SQLite handle, such as Cloudflare Durable Object storage or `node:sqlite` in
Node 24. Its runtime dependencies include Cairn, `effect`, `pg`, `@types/pg` and
`@cloudflare/workers-types`, which npm installs for you.

Entrypoints:

- `@fungi.computer/watchdog`: the Promise API, `Watchdog.make`, and the public
  job types and schemas.
- `@fungi.computer/watchdog/effect`: the same runtime as Effect values, via
  `makeRuntime`.
- `@fungi.computer/watchdog/node-sqlite`: `fromNodeSqlite(database)` for a
  caller-owned Node SQLite database. It returns `NodeSqliteOwner`; its
  `NodeSqliteCursor` provides `toArray()` and `one()`, which returns exactly one
  decoded row and throws for zero or multiple rows.
- `@fungi.computer/watchdog/d1`: a runtime over a migrated Cloudflare D1
  database.
- `@fungi.computer/watchdog/postgres`: a runtime over a migrated PostgreSQL
  database.
- `@fungi.computer/watchdog/cloudflare`: `DurableWakes` composes several domain
  owners on one native Durable Object alarm.

### Share a Durable Object alarm

Construct one `DurableWakes` per activation with native `ctx.storage` and an
ordered list of owners. Each owner's `next()` returns `{ owner, due }` or
`null`; its `drain()` owns due-work decisions, claims, retries and idempotency.

Use `wakes.commit(body)` to commit synchronous local authority and alarm intent
in one native transaction. `wakes.poke(due)` brings the shared alarm forward;
`wakes.poke(null)` repairs it after an obligation disappears. `wakes.repair()`
reconciles all owners, preserves an earlier committed alarm, and deletes the
alarm when every owner is empty. Optional `recover()` runs before inspection; it
must reconcile local state without upstream I/O.

Delegate the native `alarm()` handler to `wakes.fire()`. Concurrent calls in an
activation join one drain pass and trigger a fresh deadline check before
returning. Eligible owners run in registration order. A failed drain or deadline
read backs off that owner for one second, doubling to a minute per activation.
Later owner deadlines still apply. The native alarm persists across restarts.
Repair commits healthy owners' deadlines before surfacing a read failure. Drain
and repair failures are typed `WatchdogError` values whose `underlying`
`AggregateError` retains every drain and repair failure and its original cause.
Local authority errors from `commit` retain their identity. A later delivery or
activation can run again: native alarms are at least once, so durable work
claims remain the domain owner's responsibility. The optional `report(wake)`
callback names each selected owner once per activation. Owned Effect consumers
use `DurableWakesEffect` and its typed ports from
`@fungi.computer/watchdog/effect`; both interfaces run the same arbiter.

## Core concepts

**Jobs.** A job has a `jobId`, a `queue`, a `lane`, an integer `priority`, an
opaque JSON `payload` and an optional `recovery: { maxRecoveries, windowMs? }`.
IDs and queue names are 1 to 256 characters; lanes are 1 to 512 characters.
Owner-local construction can reserve one lane for concurrent delivery; otherwise
the lane is stored without a scheduling policy. A job moves through four states:

- `queued`: accepted and waiting.
- `running`: claimed by one tick and handed to your executor.
- `completing`: execution decided its outcome; settlement and its projection are
  pending.
- `settled`: finished, with an `outcome` of `completed`, `failed`, `cancelled`,
  `outcome_unknown` or `interrupted`, and an optional `failureReason`.

**Ingest is idempotent.** `ingest(job)` returns `queued` for a new ID and
`duplicate` for an identical replay. A replay with the same ID and different
queue, lane, priority, payload or recovery policy fails.

**One tick, one job.** `tick()` picks a ready queue head with the highest
priority, oldest first, across eligible queues. It claims that job, runs your
executor, and settles the exact claim it took. A second `tick()` on the same
runtime while one is in flight returns `{ status: "busy" }` instead of running
in parallel. Your executor returns one of `completed`, `failed` (with an
optional short `reason`), `cancelled` or `outcome_unknown`. If it throws or is
interrupted, Watchdog settles the job as `failed` with its own reason code, such
as `execution_failed` or `execution_interrupted`.

**Host ports.** You supply four things:

- `owner`: the SQLite capability shown in the quick start.
- `execute(job, signal)`: runs one claimed job. Honour the `AbortSignal`.
- `isAlive(job)`: answers whether a running job's execution still exists.
- `wake.recompute()`: arms your next timer or alarm after durable state changes.

**Completion recovery.** An exact claim first records its outcome as
`completing`. A separate transaction settles that decision and invokes the owner
projection. If this transaction fails, the decision remains durable. Each tick
retries one pending completion before taking new work. Failure surfaces
immediately; the host owns bounded wake backoff. A restart never executes
completing work again, probes its liveness or charges its recovery budget. Queue
heads report it as `running` until settlement commits; `read(jobId)` reports
`completing`.

**Disappearance recovery.** After pending completion, a tick checks the oldest
running claim. If `isAlive` returns `false`, the execution is gone. A job with
recovery budget left goes back to `queued`. Otherwise it settles as
`interrupted`. If `isAlive` throws, Watchdog does not guess. The claim stays as
it is, and an otherwise idle tick reports
`{ status: "liveness_unknown", jobId, reason }`.

An optional positive `windowMs` resets the count when that much time has elapsed
since the first charged recovery in the current window. Clock rollback does not
reset it. Without a window, the count remains a lifetime budget for that job.

**Effect owner shutdown.** The Effect runtime's `close` stops dispatch and
interrupts its owned execution. After the executor scope ends, `isDrained(job)`
must prove that foreign cleanup completed. Only then does Watchdog requeue its
exact claim without charging recovery. An absent or false drain answer leaves
the claim running and fails with `drain_failed`; reopening treats it as an
unexpected disappearance. Durable cancellation wins over the handoff. An
already-decided completion continues settlement. Further ticks return `stopped`.
The production caller is Shiitake, whose run scope supplies bounded model/tool
cleanup evidence. Promise runtimes do not expose this lifecycle operation.

**Cancellation.** `cancel({ jobId, cancellationId })` records a durable
cancellation. A queued job settles as `cancelled` on its next tick. A job the
current runtime is executing is interrupted and settles as `cancelled`.
Replaying the same `cancellationId` returns `replayed`. A different one returns
`conflict`. Once execution has durably decided, cancellation is a no-op and
returns `{ status: "decided", outcome }`, including after settlement. Pass
`onlyIfQueued: true` to refuse cancellation once a job has started.

**Lane refusal.** `failLane({ lane, reason })` terminally settles queued,
running and completing work in that lane as `failed`, retaining each job and its
bounded owner reason code. It handles at most 256 jobs per call, running jobs
first, and returns `{ settled, more }`. Repeat only while `more` is true; 256 is
a transition batch, not a cap on accepted work. Already settled history and
other lanes stay intact. Once exhausted, another call returns
`{ settled: 0, more: false }` and fires no projector. A later enqueue is new
work, not a permanent refusal marker.

On owner-local SQLite, every changed job invokes `project` in the same
transaction as its settlement. A projector throw rolls back the entire batch and
all owner projection writes. A locally running executor is interrupted after
durable refusal; its tick still awaits cleanup and reports the committed failure
without projecting it again. Replaced durable claims cannot overwrite that
failure. A refusal does not undo provider effects already accepted before it.

The shared D1/PostgreSQL adapters expose the same bounded settlement method and
fence leases in one atomic SQL mutation. They do not offer the synchronous
SQLite-only `project` callback. Hosts still own authority and must stop revoked
execution; Watchdog owns durable job settlement, not App admission.

**Owner transactions.** `runtime.transactional` is a synchronous projection for
code already inside your own SQLite transaction. `enqueueAcceptedJob` and
`recordCancellationIntent` use the same mutation as `ingest` and `cancel`, so
your domain write and the job commit or roll back together. `readQueueHead` and
`readLatestSettledJob` read queue state inside that transaction.

**Queue projection.** Pass `project` to `Watchdog.make` to receive a
`{ queue, head, settled? }` transition inside the same transaction as every
ingest, claim, cancellation, settlement, lane refusal, recovery and purge. Use
it to keep a per-queue status row in step with Watchdog. A throw from `project`
fails the transition.

**Purge.** `purge(queue)` deletes every queued job in one queue. Running,
completing and settled jobs stay.

## Scheduled work and delivery attempts

A queued job may carry `notBefore`, an absolute millisecond deadline. Watchdog
retains it as `not_before`; future queue heads hold their successors while
independent queues proceed. `wakeState(now)` returns `{ pending, nextWakeAt }`
from the same rows, including shared leases. Cancellation bypasses a future due
time. Hosts schedule now when `pending` is true, otherwise at `nextWakeAt`.

An executor may supply a code-owned `retryPolicy` with bounded backoff and
either an attempt ceiling or absolute deadline. Watchdog increments
`attempt_count` and records the fallback due time before execution. The executor
receives the reserved attempt, returns `retry` to retain the same work, and
receives an exhausted context without another receiver attempt when the budget
ends. Delivery disappearance retains that charge and does not borrow Agent
recovery quotas. The native Effect executor's `replaySafe` predicate is for work
whose entire effect is one owner transaction, such as extension timers.

## Concurrent owner-local delivery

Owner-local construction may opt into one `concurrentLane`. Only the configured
runtime type adds `tickConcurrent()`: ordinary ticks exclude that lane and the
second tick selects only it. Both slots share one store and transactional
projection, with separate busy guards and active executions. Cancellation
signals the slot owning the job; recovery inspects only the idle slot's
partition. Both slots require the queue head across lanes, ordered by running
first, then priority descending and enqueue sequence ascending. Cancelled queued
jobs can settle past a busy queue without executing.

The Effect runtime's `readSettled(limit, afterSequence, lane?)` exposes the
serial partition in enqueue order. A prefix fence withholds later settlements
until all earlier jobs in the selected partition and optional lane settle or are
purged. Concurrent receipts never consume a page slot; they remain readable by
job ID. `wakeState(now)` still covers both partitions. These owner-local
operations require no stored schema change and do not change the D1 or
PostgreSQL adapters.

For owner-local SQLite, `pruneSettledJobs(owner, { lane, throughSequence })`
removes at most 500 settled rows at or below a durably consumed cursor. Supply
the minimum cursor of **every** consumer, including stopped consumers that may
resume. A missing cursor is zero. Queued, running and completing jobs survive.
Schedule another sweep when the returned count is 500. Owners that still read
selected terminal jobs can supply `retainFromSelect`, a trusted, parameterized
SQLite query selecting the job IDs to keep. This is host code, never caller SQL.
The host remains responsible for bounding that retained set and for preserving
its request replay contract after old jobs are removed.

## Shared D1 and PostgreSQL storage

`@fungi.computer/watchdog/d1` exports `createD1Watchdog` and `watchdogD1Schema`.
`@fungi.computer/watchdog/postgres` exports `createPostgresWatchdog` and
`watchdogPostgresSchema`. Apply the package-owned schema through your migration
tool before you open a runtime. Opening a runtime never migrates a database. The
named `watchdog_execution_state` constraint identifies the current lifecycle
grammar. An obsolete grammar is refused before execution. Native prepared
admission remains part of the caller's migrated transaction; it performs no
schema repair. Owner-local SQLite applies the same refusal when opening.

These runtimes have the same `ingest`, `read`, `readQueueHead`, `tick`,
`cancel`, `failLane`, `purge` and `wakeState(now)` operations. They take
`execute`, `wake` and an optional `now` clock instead of an owner and liveness
probe. Watchdog answers liveness itself from the claim's lease.

D1 `enqueue(job)` returns a prepared statement for the producer's native batch.
`enqueueFromSelect({ text, values })` accepts a trusted native SQLite
`?NNN`-bound SELECT of `job_id`, `queue_name`, `lane`, `priority`,
`payload_json`, nullable `recovery_max` and nullable `recovery_window_ms`.
Watchdog supplies its INSERT and conflict checks. This lets a job depend on
facts conditionally inserted earlier in the same batch, without a JavaScript
read in between. PostgreSQL `enqueue(client, job)` uses the caller's checked-out
transaction client. The caller owns BEGIN, COMMIT and ROLLBACK. An identical
replay does nothing. A conflicting identity or cargo fails the whole native
transaction.

Both adapters use the same lifecycle engine as the SQLite entrypoint. Claims
stay private, with two-minute leases, ten-second renewal and bounded renewal
I/O. Execution must honour its AbortSignal. Renewal and settlement reject
expired or replaced claims. A failed liveness probe never declares an execution
dead. Database time checks stop an in-flight renewal from resurrecting an
expired claim. The optional `now` clock replaces database time for deterministic
tests. Production hosts should use the default. A durable host wake still drives
ticks and disappearance recovery after a process dies. Provider effects remain
at-least-once.

`purgeD1Queues` and `purgePostgresQueues` return parameterized erasure
statements for queues selected by trusted producer SQL. The caller joins them to
its native batch or transaction, and Watchdog stays the only owner of job
deletion SQL. These helpers remove every attempt in the selected queues and
expose no claim or settlement controls. [Carrier](../carrier/README.md) composes
them with envelope erasure.

## Weighted capacity holds

`CapacityHolds` owns weighted admission independently of job execution. It
stores IDs, unit counts, class and lifecycle metadata; keep payloads,
environments and secrets in the caller. Existing `watchdog_jobs` rows and schema
stay unchanged.

```ts
import { CapacityHolds } from "@fungi.computer/watchdog";

const holds = await CapacityHolds.make({
  owner, // fromNodeSqlite(database), or an owner-local SQLite adapter
  key: "host-capacity",
  capacity: 8,
  pooledReserve: 1, // default; units, not number of requests
  waitlistLimit: 4096,
  terminalRetentionMs: 24 * 60 * 60 * 1000, // choose the caller's replay window
  probeIntervalMs: 30_000,
  arm: (due) => wakes.poke(due),
  isAlive: (hold, signal) => bootOwner.isAlive(hold.id, hold.token, signal),
  onAdmitted: (hold) => bootOwner.wake(hold.id, hold.token),
});
// Register holds in DurableWakes' sources before accepting requests.
const result = await holds.request({ id: "boot-1", units: 2, class: "pooled" });
if (result.status === "held") {
  // The token identifies this admission. The receiver uses it to fence starts.
  await holds.release(result.hold, "ready");
}
```

### Caller authority

The hold token is a generation fence, not an authorization secret.

Use server-issued IDs unique per tenant and bound to the authorized tenant. For
a shared budget, namespace IDs by tenant. The trusted server owns the key,
checks the principal and derives IDs before calling this API. Read and request
replay return the token to that server.

Never expose read, withdraw or release directly to raw client input. Authorize
each operation in the caller, including withdrawal by ID. The ledger is a
trusted server-side mechanism; its token and IDs carry lifecycle identity.

Each budget has one atomic ledger row. Admission, capacity accounting and all
wake intents commit together using a compare-and-swap supported by SQLite, D1
and PostgreSQL. Independent runtimes cannot over-admit. Contention retries are
bounded at 64 conflicting writes, with exponential backoff and a 30-second
operation deadline. Waiting for another writer's live wake intent does not
consume that conflict budget. Ledger work is linear in retained identities,
bounded by `retainedLimit` (default and private ceiling 4096, including active,
waiting and terminal identities). A full ledger returns `ledger_full`.

Set a finite, positive `terminalRetentionMs` to the caller's replay window.
Terminal outcomes remain replayable until this age; durable wakes then compact
them even without new traffic, including probe-interrupted holds. Mutations also
prune expired outcomes before checking the ledger limit. The producer must stop
retries by expiry and must never reuse an ID for a different logical operation.
`forgetReleased` may retire a released outcome earlier only after its producer
closes replay. Replays within the window preserve their FIFO place and terminal
outcome.

Current options win when reopening a budget: the next mutation or drain refills
under the new policy and preserves active holds and their tokens. Lowering
capacity below existing usage admits nothing further until sufficient units are
released or recovered. Reconciliation re-checks queued requests against the
current capacity and reserve. An oversized waiter ends with a persisted
`{ status: "refused", reason: "too_large" }`, allowing its class to progress and
pooled starts to borrow available units. Read/replay retain that refusal through
the terminal replay window, including after capacity grows again; expiry
compacts it automatically. All writers for one key must use the same current
policy.

Within each class, heads are FIFO. A large head blocks later smaller requests in
that class. Priority heads are admitted first while leaving the protected pooled
share, even without pooled demand. `pooledReserve` defaults to one unit and must
be an integer strictly below capacity; construction rejects a budget where no
priority request can fit, including capacity one with the default reserve. A
priority request larger than capacity minus the configured reserve returns
`too_large`.

The oldest weighted pooled waiter expands its protected share to its unit count.
When weighted heads cannot coexist, the classes take turns accumulating space.
While a priority head is blocked, pooled backfill cannot repeatedly borrow
beyond the protected share and starve it. Existing holds are never preempted;
progress depends on holders releasing or being recovered, rather than a
wall-clock bound.

`request` returns `held`, `queued`, `released`, or a typed `refused` value
(`waitlist_full`, `ledger_full`, `too_large`, `identity_conflict`). `release`
accepts only the current hold token and returns true once; later or competing
releases return false. Outcomes are `ready`, `failed`, or `interrupted`.
`withdraw` terminally removes only a waiter. Active holds require a fenced
release.

`arm(due)` must persist an independent alarm no later than `due`, preserving an
earlier alarm. It runs before capacity changes; failure refuses the change. An
empty budget first persists a fenced wake intent before arming. If admission and
its rollback both fail, the typed error retains both causes in an
`AggregateError`. An early timer therefore sees durable work while admission SQL
is still in flight. The admission CAS consumes that exact intent atomically with
the new holds and wake notifications. An abandoned intent expires after 30
seconds; its late writer is refused and its timer stops. Admissible queued heads
also contribute a wake, so an owner disappearing during policy growth cannot
strand existing waiters after intent expiry. Pending intents contribute a
bounded heartbeat of at most one second (or the shorter probe interval), so an
early timer cannot strand an accepted admission after a crash.

With `DurableWakes`, use `poke(due)` and register `holds` as a source
(`next`/`drain`). D1/PostgreSQL hosts must supply the equivalent durable timer
delivery and run `drain` on that timer, including after restarts.

On its timer, `drain` probes each due holder through the existing `isAlive` host
contract. False terminally releases it as `interrupted`; true schedules another
inspection. Each probe has a `probeTimeoutMs` deadline (default 5000ms, maximum
30000ms). `isAlive(hold, signal)` receives an `AbortSignal` that aborts when its
deadline expires. Hosts must pass that signal to their I/O or release probe
resources in an abort listener. Effect-native probes are interrupted and their
finalizers run on timeout. A thrown error or timeout reports a typed liveness
failure and schedules another inspection; a timed-out probe's eventual result is
ignored. After `probeFailureLimit` consecutive unanswered probes (default 3,
maximum 64), the hold is interrupted; a successful probe resets the count. Up to
eight due holders are probed concurrently, so a slow holder cannot delay all
independent recoveries. Release and recovery admit all fitting heads and attempt
every notification, even if one receiver fails. Notifications survive reopen and
retry with the same token until acknowledged. Delivery is at least once:
`onAdmitted` must fence/deduplicate with the token and should enqueue a wake
rather than await the whole external operation. All public hold objects contain
only the declared fields, even if a caller supplied additional fields at
runtime.

Node/owner-local SQLite initializes only its new table. D1 and PostgreSQL use
`capacityHoldsD1Schema` / `capacityHoldsPostgresSchema` through the deployment
migration owner before `createD1CapacityHolds` / `createPostgresCapacityHolds`.
These are separate additive migrations and do not upgrade or rewrite job rows.
The `/effect` entry provides `makeCapacityHolds` with Effect-native host ports,
and `capacityHoldsEffect` adapts any owner runtime. Its error channel is
`CapacityHoldError`, with `invalid`, `store`, `contention`, `liveness`, and
`wake` reasons; a failed wake can follow a committed mutation, so retry by
identity.

## API reference

The generated reference is in [docs/api](docs/api/README.md). It covers four
modules:

- `@fungi.computer/watchdog`: `Watchdog.make`, `WatchdogRuntime`,
  `WatchdogOptions`, `WatchdogError`, and the job, result and SQLite owner types
  with their Effect schemas.
- `@fungi.computer/watchdog/effect`: `makeRuntime`, `WatchdogRuntimeEffect` and
  `EffectWatchdogOptions`. The Effect runtime also has
  `readSettled(limit, afterSequence?, lane?)` for paging through settled jobs.
- `@fungi.computer/watchdog/node-sqlite`: `fromNodeSqlite(database)` for a
  caller-owned Node SQLite database. It returns `NodeSqliteOwner`; its
  `NodeSqliteCursor` provides `toArray()` and `one()`, which returns exactly one
  decoded row and throws for zero or multiple rows.
- `@fungi.computer/watchdog/d1`: `createD1Watchdog`, `prepareD1Admission`,
  `watchdogD1Schema` and `purgeD1Queues`.
- `@fungi.computer/watchdog/postgres`: `createPostgresWatchdog`,
  `watchdogPostgresSchema` and `purgePostgresQueues`.

## Examples and checks

The Effect entrypoint runs the same engine without the Promise wrapper:

```ts
import * as Effect from "effect/Effect";
import { makeRuntime } from "@fungi.computer/watchdog/effect";

const runtime = await Effect.runPromise(
  makeRuntime({
    owner, // the same owner as in the quick start
    executor: { execute: () => Effect.succeed({ kind: "completed" as const }) },
    isAlive: () => Effect.succeed(true),
    wake: { recompute: () => Effect.void },
  }),
);
const result = await Effect.runPromise(runtime.tick());
```

Inside your own transaction, enqueue work with the domain write it belongs to:

```ts
owner.transactionSync(() => {
  owner.sql.exec("INSERT INTO orders (id) VALUES (?)", "order-1");
  watchdog.transactional.enqueueAcceptedJob({
    jobId: "charge-order-1",
    queue: "order-1",
    lane: "default",
    priority: 0,
    payload: { orderId: "order-1" },
    state: "queued",
  });
});
```

The package tests run the engine on a real in-memory `node:sqlite` owner. They
cover the tick lifecycle, cancellation of queued and running jobs, disappearance
recovery, failure reasons, purge, queue projection, the transactional projection
and shared-storage leases. From the package directory:

```sh
pnpm test
```

The capacity law suite uses real Node SQLite, local D1 through Wrangler, and
PostgreSQL 16 (`initdb` and `pg_ctl`). `BOTANICAL_TEST_POSTGRES_ROOT` can name a
root containing `usr/lib/postgresql/16/bin` and `usr/share/postgresql/16`.
Fixtures keep their disposable databases under the checkout's ignored
`.botanical/` directory and stop their servers after the suite.

## Limits and errors

Every failure is a `WatchdogError` with a closed `cause`:

- `store_unavailable`: the store threw, or an ingest replay conflicted with the
  stored job.
- `store_invalid`: the lifecycle schema is obsolete, or lane-refusal input
  failed its strict lane/reason decoder. Other store faults remain
  `store_unavailable`.
- `claim_unavailable`: a claim could not be taken or renewed.
- `drain_failed`: interrupted execution did not prove that foreign cleanup
  finished.
- `execution_failed`: your Promise executor threw. `tick()` does not reject. The
  job settles as `failed` with this code as its `failureReason`.
- `settlement_rejected`: the claim was replaced or expired before settlement.
- `wake_unavailable`: `wake.recompute()` threw.
- `liveness_unavailable`: `isAlive` threw.

`underlying` keeps the original thrown value for server-side diagnosis. Do not
send it to clients.

Limits and guarantees:

- One tick runs at most one job. Call `tick()` again, or from your wake, to
  drain a queue.
- Concurrency is per runtime. Open one SQLite runtime per owner. The D1 and
  PostgreSQL runtimes use leases so more than one worker can share a database.
- Delivery is at-least-once. A job recovered after a crash runs again, so make
  executor side effects idempotent.
- `outcome_unknown` is a terminal outcome. Watchdog does not retry it.
- IDs and queue names are 1 to 256 characters. Lanes and `concurrentLane` share
  one 1-to-512-character bound across job admission, storage and construction. A
  canonical 256-character identity needs 263 characters with `member:` or 265
  with `team-key:`; 512 leaves room for composition without hashing or
  truncating the identity. Fresh shared database schemas enforce the same bound.
  `failureReason` is 1 to 200 characters and should be a short code, never
  provider text.

## Contribute and license

Watchdog is MIT licensed. See [LICENSE](./LICENSE).
