import { afterEach, expect, it, vi } from "vitest";
import { DurableWakes, type DurableWakeStorage } from "../src/cloudflare.js";

afterEach(() => vi.restoreAllMocks());

function alarmStore(initial: number | null) {
  let alarm = initial;
  const writes: number[] = [];
  const storage: DurableWakeStorage = {
    getAlarm: () => Promise.resolve(alarm),
    setAlarm: (due) => {
      writes.push(due);
      alarm = due;
      return Promise.resolve();
    },
    deleteAlarm: () => {
      alarm = null;
      return Promise.resolve();
    },
    transaction: (body) => body(),
  };
  return { storage, writes, alarm: () => alarm };
}

it.each([999, 1_000])(
  "a failed drain replaces overdue alarm %i with the owner's future retry",
  async (previous) => {
    vi.spyOn(Date, "now").mockReturnValue(1_000);
    const store = alarmStore(previous);
    const drain = vi.fn(() => Promise.reject(new Error("owner unavailable")));
    const wakes: DurableWakes = new DurableWakes({
      storage: store.storage,
      sources: [{ next: () => ({ owner: "retry", due: 2_000 }), drain }],
    });

    await expect(wakes.fire()).rejects.toMatchObject({
      cause: "wake_unavailable",
    });
    expect(drain).toHaveBeenCalledOnce();
    expect(store.alarm()).toBe(2_000);
    expect(store.writes).toEqual([2_000]);
  },
);

it("new intent during recovery cannot retain the alarm currently being delivered", async () => {
  vi.spyOn(Date, "now").mockReturnValue(1_000);
  const store = alarmStore(999);
  const wakes: DurableWakes = new DurableWakes({
    storage: store.storage,
    sources: [
      {
        next: () => ({ owner: "retry", due: 2_000 }),
        drain: () => Promise.resolve(),
      },
    ],
    recover: () => wakes.poke(2_000),
  });

  await wakes.fire();
  expect(store.alarm()).toBe(2_000);
  expect(store.writes).toEqual([2_000]);
});

it("a failed drain preserves an earlier alarm that is still in the future", async () => {
  vi.spyOn(Date, "now").mockReturnValue(1_000);
  const store = alarmStore(1_500);
  const wakes: DurableWakes = new DurableWakes({
    storage: store.storage,
    sources: [
      {
        next: () => ({ owner: "retry", due: 2_000 }),
        drain: () => Promise.reject(new Error("owner unavailable")),
      },
    ],
  });

  await expect(wakes.fire()).rejects.toMatchObject({
    cause: "wake_unavailable",
  });
  expect(store.alarm()).toBe(1_500);
  expect(store.writes).toEqual([]);
});

it("an immediate intent committed during recovery survives the clock passing it", async () => {
  let now = 1_000;
  vi.spyOn(Date, "now").mockImplementation(() => now);
  const store = alarmStore(null);
  const wakes: DurableWakes = new DurableWakes({
    storage: store.storage,
    sources: [
      {
        next: () => ({ owner: "future", due: 60_000 }),
        drain: () => Promise.resolve(),
      },
    ],
    recover: async () => {
      await wakes.commit(() => undefined);
      now += 5;
    },
  });

  await wakes.fire();
  expect(store.alarm()).toBe(1_001);
  expect(store.writes).toEqual([1_001]);
});

it("rearms acceptance hidden by a delivered alarm when no source has indexed it yet", async () => {
  let now = 1_000;
  vi.spyOn(Date, "now").mockImplementation(() => now);
  const store = alarmStore(999);
  const wakes: DurableWakes = new DurableWakes({
    storage: store.storage,
    sources: [],
    recover: async () => {
      await wakes.commit(() => undefined);
      now = 1_100;
    },
  });

  await wakes.fire();
  expect(store.writes).toEqual([1_101]);
});

it("backs off repeated failures with overdue work, caps the delay and resets after recovery", async () => {
  let now = 1_000;
  vi.spyOn(Date, "now").mockImplementation(() => now);
  const store = alarmStore(now);
  let broken = true;
  const wakes = new DurableWakes({
    storage: store.storage,
    sources: [
      {
        next: () => ({ owner: "stuck", due: 0 }),
        drain: () =>
          broken ? Promise.reject(new Error("unavailable")) : Promise.resolve(),
      },
    ],
  });
  for (const delay of [1000, 2000, 4000, 8000, 16000, 32000, 60000, 60000]) {
    await expect(wakes.fire()).rejects.toMatchObject({
      cause: "wake_unavailable",
    });
    await wakes.repair();
    expect(store.alarm()).toBe(now + delay);
    now += delay;
  }
  expect(store.writes).toHaveLength(8);
  broken = false;
  await wakes.fire();
  expect(store.alarm()).toBe(now + 1);
  now++;
  broken = true;
  await expect(wakes.fire()).rejects.toMatchObject({
    cause: "wake_unavailable",
  });
  expect(store.alarm()).toBe(now + 1000);
});

it("commits another owner's earlier alarm even when a deadline read throws", async () => {
  let now = 1_000;
  vi.spyOn(Date, "now").mockImplementation(() => now);
  const store = alarmStore(null);
  const wakes = new DurableWakes({
    storage: store.storage,
    sources: [
      {
        next: () => {
          throw new Error("unreadable");
        },
        drain: () => Promise.resolve(),
      },
      {
        next: () => (now < 1100 ? { owner: "healthy", due: 1100 } : null),
        drain: () => Promise.resolve(),
      },
    ],
  });
  await expect(wakes.fire()).rejects.toMatchObject({
    cause: "wake_unavailable",
  });
  expect(store.alarm()).toBe(1100);
  now = 1100;
  await wakes.fire();
  expect(store.alarm()).toBe(2000);
  now = 2000;
  await expect(wakes.fire()).rejects.toMatchObject({
    cause: "wake_unavailable",
  });
  expect(store.alarm()).toBe(4000);
});

it.each([
  [1200, 1500],
  [1500, 1200],
])("selects the earlier of two owners at %i and %i", async (a, b) => {
  vi.spyOn(Date, "now").mockReturnValue(1000);
  const store = alarmStore(null);
  const wakes = new DurableWakes({
    storage: store.storage,
    sources: [a, b].map((due) => ({
      next: () => ({ owner: String(due), due }),
      drain: () => Promise.resolve(),
    })),
  });
  await wakes.poke(a);
  await wakes.poke(b);
  expect(store.alarm()).toBe(1200);
  await wakes.fire();
  expect(store.alarm()).toBe(1200);
});

it("repairs again when another fire joins after the lease was read", async () => {
  vi.spyOn(Date, "now").mockReturnValue(1000);
  const store = alarmStore(null);
  let due = 9000;
  let joined: Promise<void> | undefined;
  const drain = vi.fn(() => Promise.resolve());
  const wakes: DurableWakes = new DurableWakes({
    storage: store.storage,
    sources: [
      {
        next: () => {
          const observed = due;
          if (joined === undefined) {
            due = 1100;
            joined = wakes.fire();
          }
          return { owner: "lease", due: observed };
        },
        drain,
      },
    ],
  });
  await wakes.fire();
  expect(joined).toBeDefined();
  await joined;
  expect(drain).toHaveBeenCalledOnce();
  expect(store.alarm()).toBe(1100);
});

it("keeps a failed drain's retry while an earlier healthy owner runs", async () => {
  let now = 1000;
  vi.spyOn(Date, "now").mockImplementation(() => now);
  const store = alarmStore(null);
  const broken = vi.fn(() => Promise.reject(new Error("not ready")));
  const healthy = vi.fn(() => Promise.resolve());
  const wakes = new DurableWakes({
    storage: store.storage,
    sources: [
      { next: () => ({ owner: "overdue", due: 0 }), drain: broken },
      {
        next: () => (now < 1100 ? { owner: "due", due: 1100 } : null),
        drain: healthy,
      },
    ],
  });
  await expect(wakes.fire()).rejects.toMatchObject({
    cause: "wake_unavailable",
  });
  now = 1100;
  await wakes.fire();
  expect(broken).toHaveBeenCalledOnce();
  expect(healthy).toHaveBeenCalledTimes(2);
  expect(store.writes).toEqual([1100, 2000]);
});

it("retains an unindexed acceptance across the joiner's second repair", async () => {
  vi.spyOn(Date, "now").mockReturnValue(1000);
  const store = alarmStore(999);
  let joined: Promise<void> | undefined;
  const wakes: DurableWakes = new DurableWakes({
    storage: store.storage,
    sources: [],
    recover: async () => {
      if (joined === undefined) {
        joined = wakes.fire();
        await wakes.commit(() => undefined);
      }
    },
  });
  await wakes.fire();
  await joined;
  expect(store.alarm()).toBe(1001);
});
