/**
 * Trusted server-side ledger, not a client authorization boundary. Use
 * server-issued IDs unique per tenant and bound to an authorized tenant;
 * namespace IDs by tenant when a capacity budget is shared. The token is a
 * generation fence, not a secret: read and request replay return it. The caller
 * authorizes every operation and must never expose read/withdraw/release to raw
 * client input, including caller-selected IDs, tenants, keys or tokens.
 */
import * as Schema from "effect/Schema";
import * as Effect from "effect/Effect";
import type { DurableWakeSource } from "../cloudflare-types.js";
import type { SqlDatabase, SqlValue } from "./async-sql.js";
import { watchdogIds } from "./identities.js";

/** Typed operational failures; refusals are returned as values instead. */
export class CapacityHoldError extends Error {
  readonly _tag = "CapacityHoldError";
  constructor(
    readonly reason: "invalid" | "store" | "contention" | "liveness" | "wake",
    override readonly cause?: unknown,
  ) {
    super(`Watchdog capacity hold ${reason}`);
    this.name = this._tag;
  }
}

/** An opaque identity; never a payload, environment, or credential. */
export type CapacityHoldRequest = Readonly<{
  id: string;
  units: number;
  class: "priority" | "pooled";
}>;
/** Generation fence returned by read/replay; never an authorization secret. */
export type CapacityHold = CapacityHoldRequest & Readonly<{ token: string }>;
/** One terminal release is retained for the configured replay window. */
export type CapacityHoldOutcome =
  "ready" | "failed" | "interrupted" | "withdrawn";
/** A replay observes its original lifecycle within the terminal replay window. */
export type CapacityHoldResult =
  | Readonly<{ status: "held"; hold: CapacityHold }>
  | Readonly<{ status: "queued" }>
  | Readonly<{ status: "released"; outcome: CapacityHoldOutcome }>
  | Readonly<{
      status: "refused";
      reason:
        "waitlist_full" | "ledger_full" | "too_large" | "identity_conflict";
    }>;
/** Hosts must arm an independent durable wake before accepting a mutation. */
export type CapacityHoldOptions = Readonly<{
  key: string;
  capacity: number;
  /** Units protected from priority starts. Default 1; must be below capacity. */
  pooledReserve?: number;
  /** Maximum waiting requests (active holds do not count). Default 4096. */
  waitlistLimit?: number;
  /** All active, waiting and terminal identities; maximum/default 4096. */
  retainedLimit?: number;
  /** Required finite terminal replay window in milliseconds; callers stop retries by expiry. */
  terminalRetentionMs: number;
  /** Independent liveness inspection interval in milliseconds. Default 30000. */
  probeIntervalMs?: number;
  /** Per-probe deadline in milliseconds. Default 5000; maximum 30000. */
  probeTimeoutMs?: number;
  /** Consecutive unanswered probes before interruption. Default 3; maximum 64. */
  probeFailureLimit?: number;
  /** Host clock in Unix milliseconds; defaults to Date.now. */
  now?: () => number;
  /** False releases the fenced hold; stop probing when the deadline signal aborts.
   * Repeated failures interrupt at probeFailureLimit.
   */
  isAlive: (hold: CapacityHold, signal: AbortSignal) => Promise<boolean>;
  /** At least once; consumers fence/deduplicate with the hold token. */
  onAdmitted: (hold: CapacityHold) => Promise<void>;
  /** Persist an alarm no later than due; do not move an earlier alarm later.
   * Called before capacity changes. Empty admission first persists a fenced
   * wake intent, so an early timer cannot consume its wake before SQL commits.
   * With DurableWakes, use poke(due), and register this runtime as a source.
   */
  arm: (due: number) => Promise<void>;
}>;
/** DurableWakes source plus capacity lifecycle operations. */
export type CapacityHoldsRuntime = DurableWakeSource &
  Readonly<{
    /** Admit or durably queue one identity; replays retain its original place/outcome. */
    request: (request: CapacityHoldRequest) => Promise<CapacityHoldResult>;
    /** Observe the current durable lifecycle without changing it. */
    read: (id: string) => Promise<CapacityHoldResult | { status: "missing" }>;
    /** Accept exactly one terminal release using the current admission token. */
    release: (
      hold: CapacityHold,
      outcome: Exclude<CapacityHoldOutcome, "withdrawn">,
    ) => Promise<boolean>;
    /** Terminally withdraw a queued identity; active holds require a fenced release. */
    withdraw: (id: string) => Promise<boolean>;
    /** Retire early only after the producer closes replay for this identity. */
    forgetReleased: (id: string) => Promise<boolean>;
  }>;

// Schema construction is pure; existing job-only consumers can discard it.
const holdSchemas = /* @__PURE__ */ (() => {
  const Positive = Schema.Int.check(
    Schema.isGreaterThan(0),
    Schema.isLessThanOrEqualTo(Number.MAX_SAFE_INTEGER),
  );
  const Nonnegative = Schema.Int.check(
    Schema.isGreaterThanOrEqualTo(0),
    Schema.isLessThanOrEqualTo(Number.MAX_SAFE_INTEGER),
  );
  const Id = Schema.String.check(
    Schema.isMinLength(1),
    Schema.isMaxLength(256),
  );
  const Request = Schema.Struct({
    id: Id,
    units: Positive,
    class: Schema.Literals(["priority", "pooled"]),
  });
  const Hold = Schema.Struct({ ...Request.fields, token: Id });
  const Outcome = Schema.Literals([
    "ready",
    "failed",
    "interrupted",
    "withdrawn",
  ]);
  const Entry = Schema.Union([
    Schema.Struct({ ...Request.fields, state: Schema.Literal("queued") }),
    Schema.Struct({
      ...Hold.fields,
      state: Schema.Literal("held"),
      probeAt: Nonnegative,
      probeFailures: Nonnegative.check(Schema.isLessThanOrEqualTo(64)),
      notify: Schema.Boolean,
    }),
    Schema.Struct({
      ...Request.fields,
      state: Schema.Literal("released"),
      outcome: Outcome,
      terminalAt: Nonnegative,
    }),
    Schema.Struct({
      ...Request.fields,
      state: Schema.Literal("refused"),
      reason: Schema.Literal("too_large"),
      terminalAt: Nonnegative,
    }),
  ]);
  const Ledger = Schema.Struct({
    capacity: Positive,
    reserve: Positive,
    limit: Nonnegative.check(Schema.isLessThanOrEqualTo(4096)),
    retainedLimit: Positive.check(Schema.isLessThanOrEqualTo(4096)),
    interval: Positive,
    timeout: Positive.check(Schema.isLessThanOrEqualTo(30000)),
    failureLimit: Positive.check(Schema.isLessThanOrEqualTo(64)),
    retentionMs: Positive,
    turn: Schema.Literals(["priority", "pooled"]),
    entries: Schema.Array(Entry).check(Schema.isMaxLength(4096)),
    wakeIntent: Schema.NullOr(
      Schema.Struct({ token: Id, expiresAt: Nonnegative }),
    ),
  });
  const JsonLedger = Schema.fromJsonString(Ledger);
  const encode = Schema.encodeSync(JsonLedger);
  const decode = Schema.decodeUnknownSync(JsonLedger);
  return { Id, Nonnegative, Request, Hold, Ledger, encode, decode };
})();
type Ledger = typeof holdSchemas.Ledger.Type;
type Entry = Ledger["entries"][number];
// An uncommitted admission owns no units. Its bounded intent keeps an early
// alarm alive; expiry fences a delayed writer and stops abandoned polling.
const wakeIntentLeaseMs = 30_000;
const wakeIntentPollMs = 1_000;
function hasHolds(ledger: Ledger): boolean {
  return ledger.entries.some((entry) => entry.state === "held");
}

/** Additive schema only: existing Watchdog job tables are never modified. */
export const capacityHoldsSchema: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS watchdog_capacity_holds (
    budget_key TEXT PRIMARY KEY CHECK(length(budget_key) BETWEEN 1 AND 256),
    ledger TEXT NOT NULL
  )`,
];

function result(entry: Entry): CapacityHoldResult {
  switch (entry.state) {
    case "queued":
      return { status: "queued" };
    case "held":
      return { status: "held", hold: asHold(entry) };
    case "released":
      return { status: "released", outcome: entry.outcome };
    case "refused":
      return { status: "refused", reason: entry.reason };
  }
}
function asHold(entry: CapacityHold): CapacityHold {
  return {
    id: entry.id,
    units: entry.units,
    class: entry.class,
    token: entry.token,
  };
}
function terminal(
  entry: Entry,
  outcome: CapacityHoldOutcome,
  terminalAt: number,
): Entry {
  return {
    id: entry.id,
    units: entry.units,
    class: entry.class,
    state: "released",
    outcome,
    terminalAt,
  };
}

// One atomic compare-and-swap owns admission AND every resulting notification.
// This works on D1 without an interactive transaction and fences independent
// runtimes on PostgreSQL/SQLite. Callbacks never run inside the write.
export function createCapacityHolds(
  database: SqlDatabase,
  options: CapacityHoldOptions,
): CapacityHoldsRuntime {
  const { Id, Nonnegative, Request, Hold, Ledger, encode, decode } =
    holdSchemas;
  const checked = <A>(operation: () => A): A => {
    try {
      return operation();
    } catch (cause) {
      throw new CapacityHoldError("invalid", cause);
    }
  };
  const key = checked(() => Schema.decodeUnknownSync(Id)(options.key));
  const config = checked(() =>
    Schema.decodeUnknownSync(Ledger)({
      capacity: options.capacity,
      reserve: options.pooledReserve ?? 1,
      limit: options.waitlistLimit ?? options.retainedLimit ?? 4096,
      retainedLimit: options.retainedLimit ?? 4096,
      interval: options.probeIntervalMs ?? 30000,
      timeout: options.probeTimeoutMs ?? 5000,
      failureLimit: options.probeFailureLimit ?? 3,
      retentionMs: options.terminalRetentionMs,
      turn: "pooled",
      entries: [],
      wakeIntent: null,
    }),
  );
  if (config.reserve >= config.capacity || config.limit > config.retainedLimit)
    throw new CapacityHoldError("invalid");
  const now = () =>
    checked(() =>
      Schema.decodeUnknownSync(Nonnegative)((options.now ?? Date.now)()),
    );
  const query: SqlDatabase["query"] = async (statement) => {
    try {
      return await database.query(statement);
    } catch (cause) {
      throw new CapacityHoldError("store", cause);
    }
  };
  const arm = async (due: number) => {
    try {
      await options.arm(due);
    } catch (cause) {
      throw new CapacityHoldError("wake", cause);
    }
  };
  const load = async (): Promise<{
    raw: SqlValue;
    ledger: Ledger;
    reconfigured: boolean;
  }> => {
    const rows = await query({
      text: "SELECT ledger FROM watchdog_capacity_holds WHERE budget_key=$1",
      values: [key],
    });
    const raw = rows[0]?.ledger;
    if (raw === undefined)
      return { raw: null, ledger: config, reconfigured: false };
    let ledger: Ledger;
    try {
      ledger = decode(raw);
    } catch (cause) {
      throw new CapacityHoldError("store", cause);
    }
    const reconfigured =
      ledger.capacity !== config.capacity ||
      ledger.reserve !== config.reserve ||
      ledger.limit !== config.limit ||
      ledger.retainedLimit !== config.retainedLimit ||
      ledger.interval !== config.interval ||
      ledger.timeout !== config.timeout ||
      ledger.failureLimit !== config.failureLimit ||
      ledger.retentionMs !== config.retentionMs;
    return {
      raw,
      reconfigured,
      ledger: {
        ...config,
        wakeIntent: ledger.wakeIntent,
        turn: ledger.turn,
        entries: ledger.entries.map((entry) =>
          entry.state === "held" && ledger.interval !== config.interval
            ? {
                ...entry,
                probeAt: Math.min(entry.probeAt, now() + config.interval),
              }
            : entry,
        ),
      },
    };
  };
  const writeLedger = async (
    raw: SqlValue,
    ledger: Ledger,
  ): Promise<boolean> => {
    let encoded: string;
    try {
      encoded = encode(ledger);
    } catch (cause) {
      throw new CapacityHoldError("store", cause);
    }
    const rows = await query(
      raw === null
        ? {
            text: "INSERT INTO watchdog_capacity_holds(budget_key,ledger) VALUES($1,$2) ON CONFLICT(budget_key) DO NOTHING RETURNING budget_key",
            values: [key, encoded],
          }
        : {
            text: "UPDATE watchdog_capacity_holds SET ledger=$2 WHERE budget_key=$1 AND ledger=$3 RETURNING budget_key",
            values: [key, encoded, raw],
          },
    );
    return rows.length === 1;
  };
  const compact = (ledger: Ledger): Ledger => ({
    ...ledger,
    entries: ledger.entries.filter(
      (entry) =>
        (entry.state !== "released" && entry.state !== "refused") ||
        entry.terminalAt > now() - ledger.retentionMs,
    ),
  });
  const mutate = async <A>(
    change: (ledger: Ledger) => { ledger: Ledger; value: A },
  ): Promise<A> => {
    const deadline = performance.now() + wakeIntentLeaseMs;
    let delay = 10;
    const backoff = async (leaseRemaining = wakeIntentLeaseMs) => {
      const remaining = Math.min(leaseRemaining, deadline - performance.now());
      if (remaining <= 0) throw new CapacityHoldError("contention");
      await Effect.runPromise(Effect.sleep(Math.min(delay, remaining)));
      delay = Math.min(delay * 2, 1_000);
    };
    for (let attempt = 0; attempt < 64;) {
      if (performance.now() >= deadline)
        throw new CapacityHoldError("contention");
      const snapshot = await load();
      const previous = { ...snapshot, ledger: compact(snapshot.ledger) };
      const intent = previous.ledger.wakeIntent;
      if (intent !== null) {
        if (intent.expiresAt <= now()) {
          attempt++;
          if (
            !(await writeLedger(previous.raw, {
              ...previous.ledger,
              wakeIntent: null,
            }))
          )
            await backoff();
        } else {
          // Waiting on a live remote arm does not spend the CAS conflict budget.
          await backoff(intent.expiresAt - now());
        }
        continue;
      }
      attempt++;
      let changed: { ledger: Ledger; value: A };
      let encoded: string;
      try {
        changed = change(previous.ledger);
        encoded = encode(changed.ledger);
      } catch (cause) {
        throw cause instanceof CapacityHoldError
          ? cause
          : new CapacityHoldError("store", cause);
      }
      if (encoded === previous.raw) return changed.value;
      if (!hasHolds(previous.ledger) && hasHolds(changed.ledger)) {
        let marked: Ledger;
        let markedRaw: string;
        try {
          marked = {
            ...previous.ledger,
            wakeIntent: {
              token: watchdogIds.claim.generate(),
              expiresAt: now() + wakeIntentLeaseMs,
            },
          };
          markedRaw = encode(marked);
        } catch (cause) {
          throw new CapacityHoldError("store", cause);
        }
        if (!(await writeLedger(previous.raw, marked))) {
          await backoff();
          continue;
        }
        try {
          // A timer delivered before admission sees the durable intent. If it
          // expires that intent, this exact marked CAS cannot resurrect it.
          await arm(now() + 1);
          if (
            marked.wakeIntent === null ||
            marked.wakeIntent.expiresAt <= now()
          )
            throw new CapacityHoldError("contention");
          // Transitions are pure. Recompute after remote arming so a slow
          // acknowledgement does not consume the new holder's liveness window.
          const admitted = change(previous.ledger);
          if (!(await writeLedger(markedRaw, admitted.ledger)))
            throw new CapacityHoldError("contention");
          return admitted.value;
        } catch (cause) {
          try {
            // Restore the stored policy too, so a failed growth arm remains due
            // for reconciliation instead of stranding its still-queued head.
            await writeLedger(
              markedRaw,
              previous.raw === null ? config : decode(previous.raw),
            );
          } catch (rollbackCause) {
            throw new CapacityHoldError(
              cause instanceof CapacityHoldError ? cause.reason : "store",
              new AggregateError(
                [cause, rollbackCause],
                "Capacity admission and rollback failed",
              ),
            );
          }
          throw cause instanceof CapacityHoldError
            ? cause
            : new CapacityHoldError("store", cause);
        }
      }
      // A held budget already contributes a finite wake. Any concurrent drain
      // to empty changes its snapshot and forces a retry through the guard.
      await arm(now() + 1);
      try {
        const committed = change(previous.ledger);
        if (await writeLedger(previous.raw, committed.ledger))
          return committed.value;
      } catch (cause) {
        throw cause instanceof CapacityHoldError
          ? cause
          : new CapacityHoldError("store", cause);
      }
      await backoff();
    }
    throw new CapacityHoldError("contention");
  };
  const tooLarge = (request: CapacityHoldRequest, ledger: Ledger) =>
    request.units >
    (request.class === "priority"
      ? ledger.capacity - ledger.reserve
      : ledger.capacity);
  const admissions = (ledger: Ledger) => {
    const refused = new Set(
      ledger.entries
        .filter((entry) => entry.state === "queued" && tooLarge(entry, ledger))
        .map((entry) => entry.id),
    );
    const entries = ledger.entries.filter((entry) => !refused.has(entry.id));
    let used = 0;
    let priorityUsed = 0;
    for (const entry of entries)
      if (entry.state === "held") {
        used += entry.units;
        if (entry.class === "priority") priorityUsed += entry.units;
      }
    const oldestPooled = entries.find(
      (entry) => entry.state === "queued" && entry.class === "pooled",
    );
    // Grow the protected share to fit the oldest weighted pooled request.
    // Existing holds are never preempted; priority replacements cannot starve it.
    const pooledReserve = Math.max(ledger.reserve, oldestPooled?.units ?? 0);
    const priorityHead = entries.find(
      (entry) => entry.state === "queued" && entry.class === "priority",
    );
    // Incompatible weighted heads take turns accumulating space. One expanded
    // pooled start cannot renew its protected share ahead of the same priority.
    let turn = ledger.turn;
    const reserve =
      turn === "priority" &&
      priorityHead !== undefined &&
      priorityUsed + priorityHead.units > ledger.capacity - pooledReserve
        ? ledger.reserve
        : pooledReserve;
    const admitted = new Set<string>();
    let priorityBlocked = false;
    for (const className of ["priority", "pooled"] as const) {
      for (const entry of entries) {
        if (entry.state !== "queued" || entry.class !== className) continue;
        if (
          used + entry.units > ledger.capacity ||
          (className === "priority" &&
            priorityUsed + entry.units > ledger.capacity - reserve)
        ) {
          if (className === "priority") priorityBlocked = true;
          break;
        }
        // Pooled starts may borrow spare units only while no priority head waits.
        if (
          className === "pooled" &&
          priorityBlocked &&
          used - priorityUsed + entry.units >
            (turn === "pooled" ? pooledReserve : ledger.reserve)
        )
          break;
        admitted.add(entry.id);
        used += entry.units;
        if (className === "priority") priorityUsed += entry.units;
        turn = className === "priority" ? "pooled" : "priority";
      }
    }
    return {
      admitted,
      refused,
      turn,
      needsRefill: admitted.size > 0 || refused.size > 0,
    };
  };
  const refill = (ledger: Ledger): Ledger => {
    const { admitted, refused, turn } = admissions(ledger);
    const time = now();
    return {
      ...ledger,
      turn,
      entries: ledger.entries.map((entry): Entry =>
        entry.state === "queued" && refused.has(entry.id)
          ? {
              ...entry,
              state: "refused",
              reason: "too_large",
              terminalAt: time,
            }
          : entry.state === "queued" && admitted.has(entry.id)
            ? {
                ...entry,
                state: "held",
                token: watchdogIds.claim.generate(),
                probeAt: time + ledger.interval,
                probeFailures: 0,
                notify: true,
              }
            : entry,
      ),
    };
  };
  const next = async () => {
    const { ledger, reconfigured } = await load();
    let due =
      ledger.wakeIntent !== null
        ? Math.min(
            ledger.wakeIntent.expiresAt,
            now() + Math.min(ledger.interval, wakeIntentPollMs),
          )
        : reconfigured || admissions(ledger).needsRefill
          ? now()
          : Infinity;
    for (const entry of ledger.entries) {
      if (entry.state === "held")
        due = Math.min(due, entry.notify ? now() : entry.probeAt);
      else if (entry.state === "released" || entry.state === "refused")
        due = Math.min(due, entry.terminalAt + ledger.retentionMs);
    }
    return due === Infinity ? null : { owner: `capacity:${key}`, due };
  };
  const deliver = async () => {
    const { ledger } = await load();
    const pending = ledger.entries
      .filter(
        (entry): entry is Extract<Entry, { state: "held" }> =>
          entry.state === "held" && entry.notify,
      )
      .sort(
        (a, b) =>
          Number(b.class === "priority") - Number(a.class === "priority"),
      );
    // Attempt every receiver even if another fails; acknowledge successes together.
    const deliveries = await Promise.allSettled(
      pending.map(async (entry) => {
        await options.onAdmitted(asHold(entry));
        return entry.token;
      }),
    );
    const acknowledged = new Set(
      deliveries.flatMap((delivery) =>
        delivery.status === "fulfilled" ? [delivery.value] : [],
      ),
    );
    if (acknowledged.size > 0)
      await mutate((ledger) => ({
        ledger: {
          ...ledger,
          entries: ledger.entries.map((entry) =>
            entry.state === "held" && acknowledged.has(entry.token)
              ? { ...entry, notify: false }
              : entry,
          ),
        },
        value: undefined,
      }));
    const errors: unknown[] = [];
    for (const delivery of deliveries)
      if (delivery.status === "rejected") errors.push(delivery.reason);
    if (errors.length > 0)
      throw new CapacityHoldError("wake", new AggregateError(errors));
  };
  const drain = async () => {
    let snapshot = await load();
    const intent = snapshot.ledger.wakeIntent;
    if (
      (intent === null || intent.expiresAt <= now()) &&
      (snapshot.reconfigured ||
        admissions(snapshot.ledger).needsRefill ||
        compact(snapshot.ledger).entries.length !==
          snapshot.ledger.entries.length)
    ) {
      await mutate((ledger) => ({ ledger: refill(ledger), value: undefined }));
      snapshot = await load();
    }
    if (
      snapshot.ledger.wakeIntent !== null &&
      snapshot.ledger.wakeIntent.expiresAt <= now()
    ) {
      await writeLedger(snapshot.raw, { ...snapshot.ledger, wakeIntent: null });
      snapshot = await load();
    }
    const { ledger } = snapshot;
    if (!hasHolds(ledger)) {
      const wake = await next();
      if (wake !== null) await arm(wake.due);
      return;
    }
    await arm(now() + config.interval);
    const errors: unknown[] = [];
    const inspections = await Effect.runPromise(
      Effect.forEach(
        ledger.entries.filter(
          (entry): entry is Extract<Entry, { state: "held" }> =>
            entry.state === "held" && entry.probeAt <= now(),
        ),
        (entry) =>
          Effect.result(
            Effect.gen(function* () {
              const probe = yield* Effect.result(
                Effect.tryPromise({
                  try: (signal) => options.isAlive(asHold(entry), signal),
                  catch: (cause) => new CapacityHoldError("liveness", cause),
                }).pipe(
                  Effect.timeout(config.timeout),
                  Effect.mapError((cause) =>
                    cause instanceof CapacityHoldError
                      ? cause
                      : new CapacityHoldError("liveness", cause),
                  ),
                ),
              );
              if (probe._tag === "Failure") errors.push(probe.failure);
              yield* Effect.tryPromise({
                try: () =>
                  mutate((ledger) => ({
                    ledger: refill({
                      ...ledger,
                      entries: ledger.entries.map((current) => {
                        if (
                          current.state !== "held" ||
                          current.token !== entry.token ||
                          current.probeAt !== entry.probeAt
                        )
                          return current;
                        if (probe._tag === "Failure") {
                          const probeFailures = current.probeFailures + 1;
                          return probeFailures >= ledger.failureLimit
                            ? terminal(current, "interrupted", now())
                            : {
                                ...current,
                                probeFailures,
                                probeAt: now() + ledger.interval,
                              };
                        }
                        return probe.success
                          ? {
                              ...current,
                              probeFailures: 0,
                              probeAt: now() + ledger.interval,
                            }
                          : terminal(current, "interrupted", now());
                      }),
                    }),
                    value: undefined,
                  })),
                catch: (cause) =>
                  cause instanceof CapacityHoldError
                    ? cause
                    : new CapacityHoldError("store", cause),
              });
            }),
          ),
        { concurrency: 8 },
      ),
    );
    for (const inspection of inspections)
      if (inspection._tag === "Failure") errors.push(inspection.failure);
    await deliver();
    const wake = await next();
    if (wake !== null) await arm(wake.due);
    if (errors.length > 0)
      throw new CapacityHoldError("liveness", new AggregateError(errors));
  };
  return {
    next,
    drain,
    read: async (id) => {
      const { ledger } = await load();
      const entry = compact(ledger).entries.find((entry) => entry.id === id);
      return entry === undefined ? { status: "missing" } : result(entry);
    },
    request: async (input) => {
      const request = checked(() => Schema.decodeUnknownSync(Request)(input));
      const answer = await mutate<CapacityHoldResult>((before) => {
        const ledger = refill(before);
        const existing = ledger.entries.find(
          (entry) => entry.id === request.id,
        );
        if (existing !== undefined)
          return {
            ledger,
            value:
              existing.units === request.units &&
              existing.class === request.class
                ? result(existing)
                : { status: "refused", reason: "identity_conflict" },
          };
        if (tooLarge(request, ledger))
          return { ledger, value: { status: "refused", reason: "too_large" } };
        if (ledger.entries.length >= ledger.retainedLimit)
          return {
            ledger,
            value: { status: "refused", reason: "ledger_full" },
          };
        const queued: Entry = { ...request, state: "queued" };
        const filled = refill({
          ...ledger,
          entries: [...ledger.entries, queued],
        });
        const waiting = filled.entries.filter(
          (entry) => entry.state === "queued",
        ).length;
        if (waiting > ledger.limit)
          return {
            ledger,
            value: { status: "refused", reason: "waitlist_full" },
          };
        const entry = filled.entries.find((entry) => entry.id === request.id);
        if (entry === undefined) throw new CapacityHoldError("store");
        return { ledger: filled, value: result(entry) };
      });
      await deliver();
      return answer;
    },
    release: async (input, outcome) => {
      const hold = checked(() => Schema.decodeUnknownSync(Hold)(input));
      const releaseOutcome = checked(() =>
        Schema.decodeUnknownSync(
          Schema.Literals(["ready", "failed", "interrupted"]),
        )(outcome),
      );
      const accepted = await mutate((ledger) => {
        const entry = ledger.entries.find((entry) => entry.id === hold.id);
        const accepted =
          entry?.state === "held" &&
          entry.token === hold.token &&
          entry.units === hold.units &&
          entry.class === hold.class;
        return {
          ledger: accepted
            ? refill({
                ...ledger,
                entries: ledger.entries.map((current) =>
                  current.id === hold.id
                    ? terminal(current, releaseOutcome, now())
                    : current,
                ),
              })
            : refill(ledger),
          value: accepted,
        };
      });
      await deliver();
      return accepted;
    },
    withdraw: async (id) => {
      const accepted = await mutate((ledger) => {
        const entry = ledger.entries.find(
          (entry) => entry.id === id && entry.state === "queued",
        );
        return {
          ledger:
            entry === undefined
              ? refill(ledger)
              : refill({
                  ...ledger,
                  entries: ledger.entries.map((current) =>
                    current.id === id
                      ? terminal(current, "withdrawn", now())
                      : current,
                  ),
                }),
          value: entry !== undefined,
        };
      });
      await deliver();
      return accepted;
    },
    forgetReleased: (id) =>
      mutate((ledger) => {
        const entries = ledger.entries.filter(
          (entry) => entry.id !== id || entry.state !== "released",
        );
        return {
          ledger: refill({ ...ledger, entries }),
          value: entries.length !== ledger.entries.length,
        };
      }),
  };
}
