import { DatabaseSync } from "node:sqlite";
import { mkdtempSync, mkdirSync, rmSync } from "node:fs";
import { resolve } from "node:path";
import * as Effect from "effect/Effect";
import { describe, expect, it, vi } from "vitest";
import { DurableWakes } from "../src/cloudflare.js";
import {
  CapacityHolds,
  Watchdog,
  CapacityHoldError,
  type CapacityHoldOptions,
  type CapacityHoldResult,
} from "../src/index.js";
import { makeCapacityHolds } from "../src/effect.js";
import { fromNodeSqlite } from "../src/node-sqlite.js";
import { capacityHoldLaws } from "./capacity-holds-laws.fixture.js";

describe("Node SQLite capacity laws", () => {
  capacityHoldLaws(() => {
    const database = new DatabaseSync(":memory:");
    const open = (options: CapacityHoldOptions) =>
      CapacityHolds.make({ ...options, owner: fromNodeSqlite(database) });
    return Promise.resolve({
      open,
      openSnapshot: open,
      failLedgerWrites: () => {
        database.exec(
          "CREATE TRIGGER reject_holds_rollback BEFORE UPDATE ON watchdog_capacity_holds BEGIN SELECT RAISE(FAIL, 'rollback unavailable'); END",
        );
        return Promise.resolve();
      },
      close: () => {
        database.close();
        return Promise.resolve();
      },
    });
  });
});

it("retains a hold after closing the actual database and preserves existing job rows", async () => {
  const scratch = resolve("../../.botanical/watchdog-holds");
  mkdirSync(scratch, { recursive: true });
  const directory = mkdtempSync(`${scratch}/crash-`);
  const path = resolve(directory, "owner.sqlite");
  let database = new DatabaseSync(path);
  const options = {
    key: "crash",
    capacity: 2,
    terminalRetentionMs: 86_400_000,
    arm: () => Promise.resolve(),
    isAlive: () => Promise.resolve(true),
    onAdmitted: () => Promise.resolve(),
  };
  try {
    const owner = fromNodeSqlite(database);
    const jobs = await Watchdog.make({
      owner,
      execute: () => Promise.resolve({ kind: "completed" }),
      isAlive: () => Promise.resolve(true),
      wake: { recompute: () => Promise.resolve() },
    });
    await jobs.ingest({
      jobId: "old-job",
      queue: "old",
      lane: "old",
      state: "queued",
      priority: 1,
      payload: { retained: true },
    });
    const held = await (
      await CapacityHolds.make({ ...options, owner })
    ).request({ id: "held", units: 2, class: "pooled" });
    database.close();
    database = new DatabaseSync(path);
    const reopened = await CapacityHolds.make({
      ...options,
      owner: fromNodeSqlite(database),
    });
    expect(await reopened.read("held")).toEqual(held);
    expect(
      database
        .prepare("SELECT job_id,state,payload_json FROM watchdog_jobs")
        .all(),
    ).toEqual([
      { job_id: "old-job", state: "queued", payload_json: '{"retained":true}' },
    ]);
  } finally {
    database.close();
    rmSync(directory, { recursive: true, force: true });
  }
});

it("exposes typed Effect operations and native host ports", async () => {
  const database = new DatabaseSync(":memory:");
  try {
    const runtime = await Effect.runPromise(
      makeCapacityHolds({
        owner: fromNodeSqlite(database),
        key: "effect",
        capacity: 2,
        terminalRetentionMs: 86_400_000,
        arm: () => Effect.void,
        onAdmitted: () => Effect.void,
        isAlive: () => Effect.succeed(true),
      }),
    );
    const result = await Effect.runPromise(
      runtime.request({ id: "effect", units: 1, class: "pooled" }),
    );
    expect(result.status).toBe("held");
    const invalid = await Effect.runPromise(
      Effect.flip(runtime.request({ id: "bad", units: 0, class: "pooled" })),
    );
    expect(invalid).toMatchObject({
      _tag: "CapacityHoldError",
      reason: "invalid",
    });
  } finally {
    database.close();
  }
});

it("interrupts the native Effect probe and runs its finalizer on timeout", async () => {
  const database = new DatabaseSync(":memory:");
  let time = 1000;
  let supplied: AbortSignal | undefined;
  let finalized = false;
  try {
    const runtime = await Effect.runPromise(
      makeCapacityHolds({
        owner: fromNodeSqlite(database),
        key: "effect-probe-abort",
        capacity: 2,
        terminalRetentionMs: 1000,
        probeIntervalMs: 100,
        probeTimeoutMs: 25,
        now: () => time,
        arm: () => Effect.void,
        onAdmitted: () => Effect.void,
        isAlive: (_hold, signal) => {
          supplied = signal;
          return Effect.never.pipe(
            Effect.ensuring(
              Effect.sync(() => {
                finalized = true;
              }),
            ),
          );
        },
      }),
    );
    await Effect.runPromise(
      runtime.request({ id: "effect", units: 1, class: "pooled" }),
    );
    time = 1100;
    const failure = await Effect.runPromise(Effect.flip(runtime.drain));
    expect(failure.reason).toBe("liveness");
    await expect.poll(() => finalized).toBe(true);
    expect(supplied?.aborted).toBe(true);
  } finally {
    database.close();
  }
});

it("stores no caller environment or payload fields", async () => {
  const database = new DatabaseSync(":memory:");
  const notifications: unknown[] = [];
  try {
    const holds = await CapacityHolds.make({
      owner: fromNodeSqlite(database),
      key: "payload-blind",
      capacity: 2,
      terminalRetentionMs: 86_400_000,
      arm: () => Promise.resolve(),
      isAlive: () => Promise.resolve(true),
      onAdmitted: (hold) => {
        notifications.push(hold);
        return Promise.resolve();
      },
    });
    const request = {
      id: "opaque",
      units: 1,
      class: "pooled" as const,
      env: { TEST: "fixture-only-extra-field" },
      payload: "fixture-only-extra-field",
    };
    const held = await holds.request(request);
    expect(held.status).toBe("held");
    if (held.status !== "held") throw new Error("Hold not admitted");
    expect(notifications[0]).toEqual(held.hold);
    expect(Object.keys(held.hold).sort()).toEqual([
      "class",
      "id",
      "token",
      "units",
    ]);
    expect(
      database.prepare("SELECT ledger FROM watchdog_capacity_holds").get()
        ?.ledger,
    ).not.toContain("fixture-only-extra-field");
  } finally {
    database.close();
  }
});

it("DurableWakes drives recovery and stops after terminal retention", async () => {
  vi.useFakeTimers();
  vi.setSystemTime(1000);
  const database = new DatabaseSync(":memory:");
  let alarm: number | null = null;
  let dead = false;
  let wakes: DurableWakes | undefined;
  try {
    const holds = await CapacityHolds.make({
      owner: fromNodeSqlite(database),
      key: "alarm",
      capacity: 2,
      terminalRetentionMs: 200,
      probeIntervalMs: 100,
      isAlive: (hold) => Promise.resolve(hold.id !== "dead" || !dead),
      onAdmitted: () => Promise.resolve(),
      arm: (due) => {
        if (wakes === undefined) throw new Error("Alarm owner missing");
        return wakes.poke(due);
      },
    });
    wakes = new DurableWakes({
      sources: [holds],
      storage: {
        getAlarm: () => Promise.resolve(alarm),
        setAlarm: (due) => {
          alarm = due;
          return Promise.resolve();
        },
        deleteAlarm: () => {
          alarm = null;
          return Promise.resolve();
        },
        transaction: (body) => body(),
      },
    });
    await holds.request({ id: "dead", units: 2, class: "pooled" });
    await holds.request({ id: "waiting", units: 2, class: "pooled" });
    expect(alarm).toBe(1001);
    vi.setSystemTime(1001);
    await wakes.fire();
    expect(alarm).toBe(1100);
    dead = true;
    vi.setSystemTime(1100);
    await wakes.fire();
    expect(await holds.read("dead")).toEqual({
      status: "released",
      outcome: "interrupted",
    });
    const waiting = await holds.read("waiting");
    expect(waiting.status).toBe("held");
    if (waiting.status !== "held") throw new Error("Waiter not admitted");
    await holds.release(waiting.hold, "ready");
    vi.setSystemTime(1101);
    await wakes.fire();
    expect(alarm).toBe(1300);
    vi.setSystemTime(1300);
    await wakes.fire();
    expect(alarm).toBe(null);
  } finally {
    database.close();
    vi.useRealTimers();
  }
});

it("retains a wake when the timer fires before admission SQL commits", async () => {
  vi.useFakeTimers();
  vi.setSystemTime(1000);
  const database = new DatabaseSync(":memory:");
  let alarm: number | null = null;
  let deliverEarly = true;
  let wakes: DurableWakes | undefined;
  try {
    const holds = await CapacityHolds.make({
      owner: fromNodeSqlite(database),
      key: "early-alarm",
      capacity: 2,
      terminalRetentionMs: 86_400_000,
      isAlive: () => Promise.resolve(false),
      onAdmitted: () => Promise.reject(new Error("receiver offline")),
      arm: async (due) => {
        if (wakes === undefined) throw new Error("Alarm owner missing");
        await wakes.poke(due);
        if (deliverEarly) {
          deliverEarly = false;
          vi.setSystemTime(due);
          await wakes.fire();
        }
      },
    });
    wakes = new DurableWakes({
      sources: [holds],
      storage: {
        getAlarm: () => Promise.resolve(alarm),
        setAlarm: (due) => {
          alarm = due;
          return Promise.resolve();
        },
        deleteAlarm: () => {
          alarm = null;
          return Promise.resolve();
        },
        transaction: (body) => body(),
      },
    });
    await expect(
      holds.request({ id: "orphan", units: 1, class: "pooled" }),
    ).rejects.toMatchObject({ reason: "wake" });
    expect(await holds.read("orphan")).toMatchObject({ status: "held" });
    expect(alarm).not.toBe(null);
    // The independently retained alarm recovers this hold without more traffic.
    vi.setSystemTime(31_001);
    await wakes.fire();
    expect(await holds.read("orphan")).toEqual({
      status: "released",
      outcome: "interrupted",
    });
  } finally {
    database.close();
    vi.useRealTimers();
  }
});

it("expires an abandoned admission intent and fences its late writer", async () => {
  vi.useFakeTimers();
  vi.setSystemTime(1000);
  const database = new DatabaseSync(":memory:");
  let alarm: number | null = null;
  let wakes: DurableWakes | undefined;
  let releaseArm: (() => void) | undefined;
  let enteredArm: (() => void) | undefined;
  let finished: Promise<CapacityHoldResult | CapacityHoldError> | undefined;
  const stalled = new Promise<void>((resolve) => {
    releaseArm = resolve;
  });
  const started = new Promise<void>((resolve) => {
    enteredArm = resolve;
  });
  try {
    const holds = await CapacityHolds.make({
      owner: fromNodeSqlite(database),
      key: "abandoned-admission",
      capacity: 2,
      terminalRetentionMs: 86_400_000,
      isAlive: () => Promise.resolve(false),
      onAdmitted: () => Promise.resolve(),
      arm: async (due) => {
        if (wakes === undefined) throw new Error("Alarm owner missing");
        await wakes.poke(due);
        enteredArm?.();
        await stalled;
      },
    });
    wakes = new DurableWakes({
      sources: [holds],
      storage: {
        getAlarm: () => Promise.resolve(alarm),
        setAlarm: (due) => {
          alarm = due;
          return Promise.resolve();
        },
        deleteAlarm: () => {
          alarm = null;
          return Promise.resolve();
        },
        transaction: (body) => body(),
      },
    });
    finished = holds.request({ id: "late", units: 1, class: "pooled" }).then(
      (result) => result,
      (cause: unknown) =>
        cause instanceof CapacityHoldError
          ? cause
          : new CapacityHoldError("store", cause),
    );
    await started;
    expect(await holds.next()).not.toBe(null);
    // A replacement alarm pass needs no live request owner to retire the intent.
    vi.setSystemTime(31_001);
    await wakes.fire();
    expect(await holds.next()).toBe(null);
    expect(alarm).toBe(null);
    releaseArm?.();
    expect(await finished).toMatchObject({
      _tag: "CapacityHoldError",
      reason: "contention",
    });
    expect(await holds.read("late")).toEqual({ status: "missing" });
  } finally {
    releaseArm?.();
    await finished;
    database.close();
    vi.useRealTimers();
  }
});

it.each([false, true])(
  "starts the liveness window after a delayed alarm acknowledgement (occupied=%s)",
  async (occupied) => {
    const database = new DatabaseSync(":memory:");
    let time = 1000;
    let delay = false;
    try {
      const holds = await CapacityHolds.make({
        owner: fromNodeSqlite(database),
        key: "delayed-alarm",
        capacity: 2,
        terminalRetentionMs: 86_400_000,
        now: () => time,
        probeIntervalMs: 1000,
        isAlive: () => Promise.resolve(true),
        onAdmitted: () => Promise.resolve(),
        arm: () => {
          if (delay) {
            time += 500;
            delay = false;
          }
          return Promise.resolve();
        },
      });
      const earlier = occupied
        ? await holds.request({ id: "earlier", units: 1, class: "pooled" })
        : undefined;
      delay = true;
      expect(
        await holds.request({ id: "live", units: 1, class: "pooled" }),
      ).toMatchObject({ status: "held" });
      if (earlier?.status === "held")
        await holds.release(earlier.hold, "ready");
      expect(await holds.next()).toEqual({
        owner: "capacity:delayed-alarm",
        due: 2500,
      });
    } finally {
      database.close();
    }
  },
);
