import { readFile } from "node:fs/promises";
import { afterEach, expect, it } from "vitest";
import { CapacityHoldError } from "../src/index.js";
import type {
  CapacityHold,
  CapacityHoldOptions,
  CapacityHoldRequest,
  CapacityHoldsRuntime,
} from "../src/index.js";

export type HoldFixture = {
  open: (options: CapacityHoldOptions) => Promise<CapacityHoldsRuntime>;
  /** A runtime for reading one moment; it may fetch the ledger only once. */
  openSnapshot: (options: CapacityHoldOptions) => Promise<CapacityHoldsRuntime>;
  close: () => Promise<void>;
  failLedgerWrites: () => Promise<void>;
};

/**
 * Each law runs unchanged against every supported SQL owner. It gets a ledger
 * key of its own, so a law that times out and keeps writing cannot reach the
 * ledger of the next one.
 */
export function capacityHoldLaws(
  create: (key: string) => Promise<HoldFixture>,
) {
  let laws = 0;
  let close: HoldFixture["close"] | undefined;
  afterEach(async () => {
    await close?.();
    close = undefined;
  });
  const setup = async (overrides: Partial<CapacityHoldOptions> = {}) => {
    const key = `host-${String(++laws)}`;
    const fixture = await create(key);
    close = fixture.close;
    const clock = { now: 1000 };
    const admitted: CapacityHold[] = [];
    const dead = new Set<string>();
    const alarms: number[] = [];
    const options: CapacityHoldOptions = {
      key,
      capacity: 4,
      terminalRetentionMs: 86_400_000,
      probeIntervalMs: 100,
      now: () => clock.now,
      isAlive: (hold) => Promise.resolve(!dead.has(hold.id)),
      onAdmitted: (hold) => {
        admitted.push(hold);
        return Promise.resolve();
      },
      arm: (due) => {
        alarms.push(due);
        return Promise.resolve();
      },
      ...overrides,
    };
    const runtime = await fixture.open(options);
    const reopen = (changes: Partial<CapacityHoldOptions> = {}) =>
      fixture.open({ ...options, ...changes });
    const snapshot = () => fixture.openSnapshot(options);
    const hold = async (
      id: string,
      units = 1,
      className: CapacityHoldRequest["class"] = "pooled",
    ) => {
      const answer = await runtime.request({ id, units, class: className });
      if (answer.status !== "held") throw new Error(`Expected held: ${id}`);
      return answer.hold;
    };
    return {
      key,
      failLedgerWrites: fixture.failLedgerWrites,
      runtime,
      reopen,
      snapshot,
      hold,
      clock,
      dead,
      alarms,
      admitted,
    };
  };

  it("retains holds and FIFO waiters across an owner reopen", async () => {
    const f = await setup();
    const active = await f.hold("active", 4);
    await f.runtime.request({ id: "waiting", units: 2, class: "pooled" });
    const reopened = await f.reopen();
    expect(await reopened.read("active")).toEqual({
      status: "held",
      hold: active,
    });
    await reopened.release(active, "ready");
    expect(await reopened.read("waiting")).toMatchObject({ status: "held" });
    expect(f.admitted.map((hold) => hold.id)).toEqual(["active", "waiting"]);
  });

  it("records one terminal release and fences competing/late releases and replays", async () => {
    const f = await setup();
    const hold = await f.hold("once");
    const other = await f.reopen();
    expect(await other.release({ ...hold, token: "wrong" }, "failed")).toBe(
      false,
    );
    const releases = await Promise.all([
      f.runtime.release(hold, "ready"),
      other.release(hold, "failed"),
    ]);
    expect(releases.filter(Boolean)).toHaveLength(1);
    expect(await f.runtime.release(hold, "interrupted")).toBe(false);
    expect(
      await other.request({ id: "once", units: 1, class: "pooled" }),
    ).toMatchObject({ status: "released" });
    expect(f.admitted).toHaveLength(1);
  });

  it("recovers a dead holder on its independent wake without admission traffic", async () => {
    const f = await setup();
    await f.hold("dead", 4);
    await f.runtime.request({ id: "waiting", units: 4, class: "pooled" });
    f.dead.add("dead");
    expect(await f.runtime.next()).toEqual({
      owner: `capacity:${f.key}`,
      due: 1100,
    });
    f.clock.now = 1100;
    // Only the alarm delivery runs; no request or release triggers recovery.
    await (await f.reopen()).drain();
    expect(await f.runtime.read("dead")).toEqual({
      status: "released",
      outcome: "interrupted",
    });
    expect(await f.runtime.read("waiting")).toMatchObject({ status: "held" });
    expect(f.admitted.map((hold) => hold.id)).toEqual(["dead", "waiting"]);
    expect(f.alarms.some((due) => due <= 1100)).toBe(true);
  });

  it("one release admits and wakes every fitting waiter in the same pass", async () => {
    const f = await setup();
    const full = await f.hold("full", 4);
    for (const id of ["a", "b", "c"])
      await f.runtime.request({ id, units: 1, class: "pooled" });
    await f.runtime.release(full, "ready");
    expect(f.admitted.map((hold) => hold.id)).toEqual(["full", "a", "b", "c"]);
    for (const id of ["a", "b", "c"])
      expect(await f.runtime.read(id)).toMatchObject({ status: "held" });
  });

  it("orders each class FIFO and protects a weighted pooled share from priority replacements", async () => {
    const f = await setup();
    const full = await f.hold("full", 4);
    for (const [id, units, className] of [
      ["pool-first", 2, "pooled"],
      ["priority-first", 1, "priority"],
      ["priority-second", 1, "priority"],
      ["priority-third", 1, "priority"],
      ["pool-second", 1, "pooled"],
    ] as const)
      await f.runtime.request({ id, units, class: className });
    await f.runtime.release(full, "ready");
    expect(f.admitted.map((hold) => hold.id)).toEqual([
      "full",
      "priority-first",
      "priority-second",
      "pool-first",
    ]);
    const pool = f.admitted.find((hold) => hold.id === "pool-first");
    if (pool === undefined)
      throw new Error("Pooled reserve did not admit its oldest waiter");
    await f.runtime.release(pool, "ready");
    expect(f.admitted.slice(-2).map((hold) => hold.id)).toEqual([
      "priority-third",
      "pool-second",
    ]);
    // The one-unit default remains protected even with no pooled waiter.
    expect(
      await f.runtime.request({
        id: "excess-priority",
        units: 1,
        class: "priority",
      }),
    ).toEqual({ status: "queued" });
  });

  it("shares progress between incompatible weighted class heads", async () => {
    const f = await setup();
    const a = await f.hold("pool-a", 2);
    const b = await f.hold("pool-b", 2);
    await f.runtime.request({ id: "priority-a", units: 3, class: "priority" });
    await f.runtime.request({ id: "pool-next", units: 2, class: "pooled" });
    await f.runtime.release(a, "ready");
    await f.runtime.release(b, "ready");
    const priority = await f.runtime.read("priority-a");
    expect(priority.status).toBe("held");
    await f.runtime.request({
      id: "priority-next",
      units: 3,
      class: "priority",
    });
    if (priority.status !== "held")
      throw new Error("Priority head did not progress");
    await f.runtime.release(priority.hold, "ready");
    const pooled = await f.runtime.read("pool-next");
    expect(pooled.status).toBe("held");
    expect(await f.runtime.read("priority-next")).toEqual({ status: "queued" });
    if (pooled.status !== "held")
      throw new Error("Pooled head did not progress");
    await f.runtime.release(pooled.hold, "ready");
    expect(await f.runtime.read("priority-next")).toMatchObject({
      status: "held",
    });
  });

  it("does not let pooled backfill starve a blocked priority head", async () => {
    const f = await setup();
    const runningPriority = await f.hold("running-priority", 2, "priority");
    const runningPool = await f.hold("running-pool", 2);
    await f.runtime.request({
      id: "large-priority",
      units: 3,
      class: "priority",
    });
    await f.runtime.release(runningPool, "ready");
    await f.hold("reserved-pool");
    for (const id of ["stream-a", "stream-b", "stream-c"])
      expect(
        await f.runtime.request({ id, units: 1, class: "pooled" }),
      ).toEqual({
        status: "queued",
      });
    await f.runtime.release(runningPriority, "ready");
    expect(await f.runtime.read("large-priority")).toMatchObject({
      status: "held",
    });
    expect(await f.runtime.read("stream-a")).toEqual({ status: "queued" });
  });

  it("never exceeds capacity under generated concurrent weighted requests/releases", async () => {
    const f = await setup({ capacity: 9, waitlistLimit: 256 });
    const other = await f.reopen();
    const ids: string[] = [];
    let seed = 0x1234;
    const random = () => {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      return seed;
    };
    for (let round = 0; round < 25; round++) {
      const requests = Array.from({ length: 4 }, (_, index) => {
        const id = `r${String(round)}-${String(index)}`;
        ids.push(id);
        return (index % 2 === 0 ? f.runtime : other).request({
          id,
          units: 1 + (random() % 5),
          class: (random() >>> 16) % 2 === 0 ? "priority" : "pooled",
        });
      });
      await Promise.all(requests);
      const snapshot = await f.snapshot();
      const rows = await Promise.all(ids.map((id) => snapshot.read(id)));
      expect(rows.filter((row) => row.status === "missing")).toEqual([]);
      const holds = rows.flatMap((row) =>
        row.status === "held" ? [row.hold] : [],
      );
      expect(
        holds.reduce((total, hold) => total + hold.units, 0),
      ).toBeLessThanOrEqual(9);
      await Promise.all(
        holds
          .filter(() => random() % 3 !== 0)
          .map((hold) => other.release(hold, "ready")),
      );
    }
    // Both owners must see exactly what the last snapshot shows.
    const last = await f.snapshot();
    const rows = await Promise.all(ids.map((id) => last.read(id)));
    for (const runtime of [f.runtime, other])
      expect(await Promise.all(ids.map((id) => runtime.read(id)))).toEqual(
        rows,
      );
  });

  it("bounds the waitlist with a typed refusal", async () => {
    const f = await setup({ waitlistLimit: 1 });
    const full = await f.hold("full", 4);
    expect(
      await f.runtime.request({ id: "first", units: 1, class: "pooled" }),
    ).toEqual({ status: "queued" });
    expect(
      await f.runtime.request({ id: "first", units: 1, class: "pooled" }),
    ).toEqual({ status: "queued" });
    expect(
      await f.runtime.request({ id: "overflow", units: 1, class: "pooled" }),
    ).toEqual({ status: "refused", reason: "waitlist_full" });
    expect(await f.runtime.read("overflow")).toEqual({ status: "missing" });
    await f.runtime.release(full, "ready");
    expect(await f.runtime.read("first")).toMatchObject({ status: "held" });
  });

  it("supports direct-only admission with a zero waitlist", async () => {
    const f = await setup({ waitlistLimit: 0 });
    const full = await f.hold("full", 4);
    expect(
      await f.runtime.request({ id: "waiting", units: 1, class: "pooled" }),
    ).toEqual({ status: "refused", reason: "waitlist_full" });
    await f.runtime.release(full, "ready");
    expect((await f.hold("next", 4)).units).toBe(4);
  });

  it("refuses incompatible identities and impossible weights without changing the ledger", async () => {
    const f = await setup();
    await f.hold("same", 2);
    expect(
      await f.runtime.request({ id: "same", units: 1, class: "pooled" }),
    ).toEqual({ status: "refused", reason: "identity_conflict" });
    expect(
      await f.runtime.request({ id: "large", units: 5, class: "pooled" }),
    ).toEqual({ status: "refused", reason: "too_large" });
    expect(
      await f.runtime.request({ id: "reserved", units: 4, class: "priority" }),
    ).toEqual({ status: "refused", reason: "too_large" });
    await expect(
      f.runtime.request({ id: "invalid", units: 0, class: "pooled" }),
    ).rejects.toMatchObject({ reason: "invalid" });
  });

  it("bounds retained identities and frees only producer-closed terminal rows", async () => {
    const f = await setup({ retainedLimit: 2 });
    const first = await f.hold("first");
    await f.runtime.release(first, "ready");
    await f.hold("second");
    expect(
      await f.runtime.request({ id: "third", units: 1, class: "pooled" }),
    ).toEqual({ status: "refused", reason: "ledger_full" });
    expect(await f.runtime.forgetReleased("first")).toBe(true);
    expect((await f.hold("third")).id).toBe("third");
  });

  it("retains every failed wake for replay while waking other admitted waiters", async () => {
    const calls: string[] = [];
    let fail = true;
    const f = await setup({
      onAdmitted: (hold) => {
        calls.push(hold.id);
        return hold.id === "a" && fail
          ? Promise.reject(new Error("unavailable"))
          : Promise.resolve();
      },
    });
    const full = await f.hold("full", 4);
    for (const id of ["a", "b"])
      await f.runtime.request({ id, units: 1, class: "pooled" });
    await expect(f.runtime.release(full, "ready")).rejects.toMatchObject({
      _tag: "CapacityHoldError",
      reason: "wake",
    });
    expect(calls).toEqual(["full", "a", "b"]);
    const before = await f.runtime.read("a");
    fail = false;
    await (await f.reopen()).drain();
    expect(calls).toEqual(["full", "a", "b", "a"]);
    expect(await f.runtime.read("a")).toEqual(before);
  });

  it("a failed liveness probe retains capacity and leaves a retry wake", async () => {
    const f = await setup({
      isAlive: () => Promise.reject(new Error("unknown")),
    });
    const hold = await f.hold("unknown", 4);
    f.clock.now = 1100;
    await expect(f.runtime.drain()).rejects.toMatchObject({
      reason: "liveness",
    });
    expect(await f.runtime.read("unknown")).toEqual({ status: "held", hold });
    expect(await f.runtime.next()).toMatchObject({ due: 1200 });
  });

  it("bounds parallel probes so a slow holder cannot block independent recovery", async () => {
    let slowEntered!: () => void;
    let resumeSlow!: () => void;
    let resumeFast!: () => void;
    const slowStarted = new Promise<void>((resolve) => {
      slowEntered = resolve;
    });
    let fastStarted = false;
    const slowGate = new Promise<void>((resolve) => {
      resumeSlow = resolve;
    });
    const fastGate = new Promise<void>((resolve) => {
      resumeFast = resolve;
    });
    let active = 0;
    let peak = 0;
    const f = await setup({
      capacity: 18,
      isAlive: async (hold) => {
        active++;
        peak = Math.max(peak, active);
        if (hold.id === "slow") {
          slowEntered();
          await slowGate;
        } else {
          fastStarted = true;
          await fastGate;
        }
        active--;
        return hold.id === "slow";
      },
    });
    await f.hold("slow");
    for (let i = 0; i < 17; i++) await f.hold(`fast-${String(i)}`);
    f.clock.now = 1100;
    const drain = f.runtime.drain();
    await slowStarted;
    try {
      await expect.poll(() => fastStarted).toBe(true);
      resumeFast();
      await expect
        .poll(async () => (await f.runtime.read("fast-0")).status)
        .toBe("released");
    } finally {
      resumeFast();
      resumeSlow();
      await drain;
    }
    expect(peak).toBeGreaterThan(1);
    expect(peak).toBeLessThanOrEqual(8);
  });

  it("preserves both the original arm failure and failed rollback cause", async () => {
    const armFailure = new Error("arm failed before admission");
    const f = await setup({
      arm: async () => {
        await f.failLedgerWrites();
        throw armFailure;
      },
    });
    const failure: unknown = await f.runtime
      .request({ id: "unaccepted", units: 1, class: "pooled" })
      .then(
        () => null,
        (cause: unknown) => cause,
      );
    expect(failure).toBeInstanceOf(CapacityHoldError);
    if (!(failure instanceof CapacityHoldError))
      throw new Error("Missing capacity failure");
    expect(failure.reason).toBe("wake");
    expect(failure.cause).toBeInstanceOf(AggregateError);
    if (!(failure.cause instanceof AggregateError))
      throw new Error("Missing aggregate causes");
    expect(failure.cause.errors).toEqual([
      expect.objectContaining({ reason: "wake", cause: armFailure }),
      expect.objectContaining({ reason: "store" }),
    ]);
  });

  it("expires orphaned terminal identities on a durable retention wake", async () => {
    const f = await setup({ retainedLimit: 1, terminalRetentionMs: 100 });
    await f.hold("orphaned", 4);
    f.dead.add("orphaned");
    f.clock.now = 1100;
    await f.runtime.drain();
    expect(await f.runtime.read("orphaned")).toEqual({
      status: "released",
      outcome: "interrupted",
    });
    expect(await f.runtime.next()).toMatchObject({ due: 1200 });
    f.clock.now = 1199;
    expect(
      await f.runtime.request({ id: "next", units: 1, class: "pooled" }),
    ).toEqual({ status: "refused", reason: "ledger_full" });
    f.clock.now = 1200;
    await (await f.reopen()).drain();
    expect(await f.runtime.read("orphaned")).toEqual({ status: "missing" });
    expect(await f.runtime.next()).toBe(null);
    expect((await f.hold("next")).id).toBe("next");
  });

  it("documents caller authority and keeps server-issued tenant IDs independent", async () => {
    const f = await setup();
    const a = await f.hold("tenant-a/server-boot-1", 2);
    await f.hold("tenant-b/server-boot-1", 2);
    expect(await f.runtime.read(a.id)).toEqual({ status: "held", hold: a });
    expect(
      await f.runtime.request({ id: a.id, units: 2, class: "pooled" }),
    ).toEqual({ status: "held", hold: a });
    await f.runtime.request({
      id: "tenant-a/server-wait-1",
      units: 1,
      class: "pooled",
    });
    await f.runtime.request({
      id: "tenant-b/server-wait-1",
      units: 1,
      class: "pooled",
    });
    expect(await f.runtime.withdraw("tenant-a/server-wait-1")).toBe(true);
    expect(await f.runtime.read("tenant-b/server-wait-1")).toEqual({
      status: "queued",
    });
    const contract = await readFile(
      new URL("../README.md", import.meta.url),
      "utf8",
    );
    expect(contract).toContain(
      "The hold token is a generation fence, not an authorization secret.",
    );
    expect(contract).toContain(
      "Use server-issued IDs unique per tenant and bound to the authorized tenant.",
    );
    expect(contract).toContain(
      "Never expose read, withdraw or release directly to raw client input.",
    );
  });

  it.each([{ capacity: 1 }, { capacity: 4, pooledReserve: 4 }])(
    "rejects a budget whose reserve leaves no priority capacity: %j",
    async (policy) => {
      await expect(setup(policy)).rejects.toMatchObject({
        _tag: "CapacityHoldError",
        reason: "invalid",
      });
    },
  );

  it("refuses an oversized queued priority head after capacity shrinks", async () => {
    const f = await setup({ capacity: 6 });
    const active = await f.hold("existing", 6);
    const oversized = { id: "oversized", units: 4, class: "priority" as const };
    await f.runtime.request(oversized);
    await f.runtime.request({
      id: "priority-behind",
      units: 1,
      class: "priority",
    });
    await f.runtime.request({ id: "pooled-behind", units: 3, class: "pooled" });
    const shrunk = await f.reopen({ capacity: 4 });
    await shrunk.drain();
    expect(await shrunk.read("existing")).toEqual({
      status: "held",
      hold: active,
    });
    expect(await shrunk.read("oversized")).toEqual({
      status: "refused",
      reason: "too_large",
    });
    await shrunk.release(active, "ready");
    expect(await shrunk.read("priority-behind")).toMatchObject({
      status: "held",
    });
    expect(await shrunk.read("pooled-behind")).toMatchObject({
      status: "held",
    });
    expect(f.admitted.map((hold) => hold.id)).toEqual([
      "existing",
      "priority-behind",
      "pooled-behind",
    ]);
    const grown = await f.reopen({ capacity: 6 });
    expect(await grown.request(oversized)).toEqual({
      status: "refused",
      reason: "too_large",
    });
    f.clock.now += 86_400_000;
    await grown.drain();
    expect(await grown.read("oversized")).toEqual({ status: "missing" });
  });

  it("reconciles changed policy on reopen without replacing live holds", async () => {
    const f = await setup({ waitlistLimit: 8, retainedLimit: 8 });
    const active = await f.hold("existing", 4);
    await f.runtime.request({ id: "waiting", units: 2, class: "pooled" });
    const grown = await f.reopen({
      capacity: 6,
      pooledReserve: 2,
      waitlistLimit: 1,
      retainedLimit: 4,
      probeIntervalMs: 200,
      probeFailureLimit: 4,
    });
    expect(await grown.read("existing")).toEqual({
      status: "held",
      hold: active,
    });
    expect(await grown.next()).toMatchObject({ due: 1000 });
    await grown.drain();
    const admitted = await grown.read("waiting");
    expect(admitted.status).toBe("held");
    const shrunk = await f.reopen({ capacity: 2 });
    await shrunk.drain();
    expect(await shrunk.read("existing")).toEqual({
      status: "held",
      hold: active,
    });
    expect(await shrunk.read("waiting")).toEqual(admitted);
    expect(
      await shrunk.request({ id: "later", units: 1, class: "pooled" }),
    ).toEqual({ status: "queued" });
    await shrunk.release(active, "ready");
    expect(await shrunk.read("later")).toEqual({ status: "queued" });
    if (admitted.status !== "held") throw new Error("Missing admitted waiter");
    await shrunk.release(admitted.hold, "ready");
    expect(await shrunk.read("later")).toMatchObject({ status: "held" });
  });

  it("preserves the prior policy when growth admission cannot arm", async () => {
    let fail = false;
    const f = await setup({
      capacity: 6,
      arm: () =>
        fail
          ? Promise.reject(new Error("alarm unavailable"))
          : Promise.resolve(),
    });
    const active = await f.hold("active", 3);
    await f.hold("retained", 3);
    await f.runtime.request({ id: "waiting", units: 3, class: "priority" });
    await (await f.reopen({ capacity: 4 })).release(active, "ready");
    const grown = await f.reopen({ capacity: 6 });
    fail = true;
    await expect(grown.drain()).rejects.toMatchObject({ reason: "wake" });
    fail = false;
    expect(await grown.next()).toMatchObject({ due: 1000 });
    await grown.drain();
    expect(await grown.read("waiting")).toMatchObject({ status: "held" });
  });

  it.each(["release", "withdraw", "forgetReleased"] as const)(
    "reconciles growth even when %s changes no identity",
    async (operation) => {
      const f = await setup({ capacity: 6 });
      const active = await f.hold("active", 3);
      await f.hold("retained", 3);
      await f.runtime.request({ id: "waiting", units: 3, class: "priority" });
      await (await f.reopen({ capacity: 4 })).release(active, "ready");
      const grown = await f.reopen({ capacity: 6 });
      const changed =
        operation === "release"
          ? await grown.release(active, "ready")
          : await grown[operation]("missing");
      expect(changed).toBe(false);
      expect(await grown.read("waiting")).toMatchObject({ status: "held" });
      await grown.drain();
      expect(f.admitted.filter((hold) => hold.id === "waiting")).toHaveLength(
        1,
      );
    },
  );

  it("recovers a waiter while its capacity-growth drain owner is stalled", async () => {
    let entered!: () => void;
    let resume!: () => void;
    const started = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      resume = resolve;
    });
    let stalled = false;
    const f = await setup({
      capacity: 6,
      arm: async () => {
        if (stalled) {
          entered();
          await gate;
        }
      },
    });
    const active = await f.hold("active", 3);
    const retained = await f.hold("retained", 3);
    await f.runtime.request({ id: "waiting", units: 3, class: "priority" });
    const constrained = await f.reopen({ capacity: 4 });
    await constrained.release(active, "ready");
    expect(await constrained.read("waiting")).toEqual({ status: "queued" });
    stalled = true;
    const growing = await f.reopen({ capacity: 6 });
    const original = growing.drain().then(
      () => undefined,
      (cause: unknown) => cause,
    );
    await started;
    const recovered = await f.reopen({
      capacity: 6,
      arm: () => Promise.resolve(),
    });
    let admitted: Awaited<ReturnType<CapacityHoldsRuntime["read"]>> | undefined;
    try {
      expect(await recovered.read("waiting")).toEqual({ status: "queued" });
      expect(await recovered.read("retained")).toEqual({
        status: "held",
        hold: retained,
      });
      f.clock.now = 1050;
      expect(await recovered.next()).toMatchObject({ due: 1050 });
      await recovered.drain();
      admitted = await recovered.read("waiting");
      expect(admitted).toMatchObject({ status: "held" });
      expect(f.admitted.filter((hold) => hold.id === "waiting")).toHaveLength(
        1,
      );
    } finally {
      resume();
      expect(await original).toBeUndefined();
    }
    expect(await recovered.read("waiting")).toEqual(admitted);
    expect(await recovered.read("retained")).toEqual({
      status: "held",
      hold: retained,
    });
    expect(f.admitted.filter((hold) => hold.id === "waiting")).toHaveLength(1);
    expect(await recovered.next()).toMatchObject({ due: 1100 });
  });

  it("fences a disappeared admission owner across policy growth", async () => {
    let entered!: () => void;
    let resume!: () => void;
    const started = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      resume = resolve;
    });
    const f = await setup({
      arm: async () => {
        entered();
        await gate;
      },
    });
    const original = f.runtime
      .request({ id: "uncommitted", units: 4, class: "pooled" })
      .then(
        () => undefined,
        (cause: unknown) => cause,
      );
    await started;
    const recovered = await f.reopen({
      capacity: 6,
      arm: () => Promise.resolve(),
    });
    try {
      expect(await recovered.next()).toMatchObject({ due: 1100 });
      f.clock.now = 31_001;
      await recovered.drain();
      expect(await recovered.read("uncommitted")).toEqual({
        status: "missing",
      });
      expect(
        await recovered.request({ id: "waiting", units: 3, class: "priority" }),
      ).toMatchObject({ status: "held" });
    } finally {
      resume();
      expect(await original).toMatchObject({ reason: "contention" });
    }
    expect(await recovered.read("waiting")).toMatchObject({ status: "held" });
  });

  it("refills a replayed waiter when the current policy grows", async () => {
    const f = await setup({ capacity: 6 });
    const active = await f.hold("active", 3);
    await f.hold("retained", 3);
    const waiting = { id: "waiting", units: 3, class: "priority" as const };
    expect(await f.runtime.request(waiting)).toEqual({ status: "queued" });
    const smaller = await f.reopen({ capacity: 4 });
    await smaller.release(active, "ready");
    expect(await smaller.read("waiting")).toEqual({ status: "queued" });
    const grown = await f.reopen({ capacity: 6 });
    expect(await grown.request(waiting)).toMatchObject({ status: "held" });
    expect(f.admitted.filter((hold) => hold.id === "waiting")).toHaveLength(1);
  });

  it("waits through a slow durable arm instead of spinning into contention", async () => {
    let entered!: () => void;
    let resume!: () => void;
    const started = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      resume = resolve;
    });
    let first = true;
    const f = await setup({
      arm: () => {
        if (!first) return Promise.resolve();
        first = false;
        entered();
        return gate;
      },
    });
    const initial = f.runtime.request({
      id: "first",
      units: 1,
      class: "pooled",
    });
    await started;
    let failure: unknown;
    const concurrent = (await f.reopen())
      .request({ id: "second", units: 1, class: "pooled" })
      .catch((cause: unknown) => {
        failure = cause;
        return null;
      });
    try {
      await new Promise((resolve) => setTimeout(resolve, 2000));
    } finally {
      resume();
    }
    await initial;
    await concurrent;
    expect(failure).toBeUndefined();
    expect(await f.runtime.read("second")).toMatchObject({ status: "held" });
  });

  it("aborts timed-out probes so cooperative holders stop running", async () => {
    const signals: AbortSignal[] = [];
    const stopped: string[] = [];
    const f = await setup({
      probeTimeoutMs: 25,
      probeFailureLimit: 1,
      isAlive: (hold, signal) =>
        new Promise<boolean>((_resolve, reject) => {
          signals.push(signal);
          signal.addEventListener(
            "abort",
            () => {
              stopped.push(hold.id);
              reject(new Error("Probe aborted"));
            },
            { once: true },
          );
        }),
    });
    await f.hold("stuck", 4);
    await f.runtime.request({ id: "waiting", units: 1, class: "pooled" });
    f.clock.now = 1100;
    await expect(f.runtime.drain()).rejects.toMatchObject({
      reason: "liveness",
    });
    expect(stopped).toEqual(["stuck"]);
    expect(signals).toHaveLength(1);
    expect(signals[0]?.aborted).toBe(true);
    expect(await f.runtime.read("stuck")).toEqual({
      status: "released",
      outcome: "interrupted",
    });
    expect(await f.runtime.read("waiting")).toMatchObject({ status: "held" });
    expect(f.alarms.at(-1)).toBe(1200);
  });

  it("times out never-settling probes while delivering and re-arming", async () => {
    let deliver = false;
    const notifications: string[] = [];
    const f = await setup({
      probeTimeoutMs: 25,
      probeFailureLimit: 2,
      isAlive: () =>
        new Promise<boolean>(() => {
          // A disconnected holder never answers this probe.
        }),
      onAdmitted: (hold) => {
        if (!deliver) return Promise.reject(new Error("receiver offline"));
        notifications.push(hold.id);
        return Promise.resolve();
      },
    });
    await expect(
      f.runtime.request({ id: "stuck", units: 4, class: "pooled" }),
    ).rejects.toMatchObject({ reason: "wake" });
    await expect(
      f.runtime.request({ id: "waiting", units: 1, class: "pooled" }),
    ).rejects.toMatchObject({ reason: "wake" });
    const active = await f.runtime.read("stuck");
    deliver = true;
    const boundedDrain = async (runtime: CapacityHoldsRuntime) => {
      let settled = false;
      const outcome = runtime
        .drain()
        .then(
          () => ({ status: "ok" as const }),
          (cause: unknown) => ({ status: "error" as const, cause }),
        )
        .finally(() => {
          settled = true;
        });
      await expect.poll(() => settled).toBe(true);
      return outcome;
    };
    f.clock.now = 1100;
    const first = await boundedDrain(f.runtime);
    expect(first).toMatchObject({
      status: "error",
      cause: { reason: "liveness" },
    });
    expect(notifications).toEqual(["stuck"]);
    expect(await f.runtime.read("stuck")).toEqual(active);
    expect(await f.runtime.next()).toMatchObject({ due: 1200 });
    expect(f.alarms.at(-1)).toBe(1200);
    f.clock.now = 1200;
    expect(await boundedDrain(await f.reopen())).toMatchObject({
      status: "error",
      cause: { reason: "liveness" },
    });
    expect(await f.runtime.read("stuck")).toEqual({
      status: "released",
      outcome: "interrupted",
    });
    expect(await f.runtime.read("waiting")).toMatchObject({ status: "held" });
    expect(notifications).toEqual(["stuck", "waiting"]);
    expect(f.alarms.at(-1)).toBe(1300);
  });

  it("interrupts a stranded hold after bounded consecutive probe failures", async () => {
    const f = await setup({
      probeFailureLimit: 2,
      isAlive: () => Promise.reject(new Error("probe unavailable")),
    });
    const active = await f.hold("stranded", 4);
    await f.runtime.request({ id: "waiting", units: 1, class: "pooled" });
    f.clock.now = 1100;
    await expect(f.runtime.drain()).rejects.toMatchObject({
      reason: "liveness",
    });
    expect(await f.runtime.read("stranded")).toEqual({
      status: "held",
      hold: active,
    });
    expect(await f.runtime.next()).toMatchObject({ due: 1200 });
    f.clock.now = 1200;
    await expect((await f.reopen()).drain()).rejects.toMatchObject({
      reason: "liveness",
    });
    expect(await f.runtime.read("stranded")).toEqual({
      status: "released",
      outcome: "interrupted",
    });
    expect(await f.runtime.read("waiting")).toMatchObject({ status: "held" });
  });

  it("an empty drain creates no recurring maintenance alarm", async () => {
    const f = await setup();
    await f.runtime.drain();
    expect(f.alarms).toEqual([]);
    const active = await f.hold("active");
    await f.runtime.release(active, "ready");
    f.clock.now += 86_400_000;
    await f.runtime.drain();
    const count = f.alarms.length;
    await f.runtime.drain();
    expect(f.alarms).toHaveLength(count);
    expect(await f.runtime.next()).toBe(null);
  });

  it("refuses mutations if durable wake arming fails", async () => {
    const f = await setup({
      arm: () => Promise.reject(new Error("alarm unavailable")),
    });
    await expect(f.hold("unsafe")).rejects.toMatchObject({ reason: "wake" });
    expect(await f.runtime.read("unsafe")).toEqual({ status: "missing" });
  });

  it("withdraws only waiting identities and forgets only closed terminal identities", async () => {
    const f = await setup();
    const hold = await f.hold("active", 4);
    await f.runtime.request({ id: "withdraw", units: 1, class: "pooled" });
    expect(await f.runtime.withdraw("active")).toBe(false);
    expect(await f.runtime.withdraw("withdraw")).toBe(true);
    expect(await f.runtime.withdraw("withdraw")).toBe(false);
    expect(await f.runtime.forgetReleased("active")).toBe(false);
    expect(await f.runtime.forgetReleased("withdraw")).toBe(true);
    expect(await f.runtime.read("withdraw")).toEqual({ status: "missing" });
    await f.runtime.release(hold, "ready");
  });
}
