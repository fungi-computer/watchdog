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
