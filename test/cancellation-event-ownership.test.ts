import { vi } from "vitest";

// A Durable Object host attributes every turn to one event through V8's
// continuation-preserved data: a promise reaction keeps the event that
// registered it. celld's AsyncResource restores only the ALS frame, not that
// event, so Effect's per-fiber AsyncResource does not move a synchronously
// resumed fiber back to its own event. Hide AsyncResource from Effect here so
// AsyncLocalStorage below stands for that event, as celld's rider does.
vi.hoisted(() => {
  const builtin = process.getBuiltinModule.bind(process);
  vi.spyOn(process, "getBuiltinModule").mockImplementation((id: string) => {
    const loaded = builtin(id);
    return loaded !== undefined &&
      (id === "node:async_hooks" || id === "async_hooks")
      ? { ...loaded, AsyncResource: undefined }
      : loaded;
  });
});

import { AsyncLocalStorage } from "node:async_hooks";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import { expect, it } from "vitest";

import { makeRuntime } from "../src/effect.js";
import { createSqliteOwnerFixture } from "./sqlite-owner.fixture.js";

type HostEvent =
  "alarm" | "cancel request" | "lane failure" | "lease reclaim" | "next alarm";

it("stops a cancelled execution in the event running its tick, not in the cancelling request", async () => {
  // The request that cancels answers at once and then retires. Cleanup and
  // settlement it ran itself would outlive the event that drives them, so the
  // tick never settles and the Session stays busy (staging, 2026-12-19).
  const event = new AsyncLocalStorage<HostEvent>();
  const fixture = createSqliteOwnerFixture();
  try {
    const started = await Effect.runPromise(Deferred.make<undefined>());
    const cleanupEvents: (HostEvent | undefined)[] = [];
    const runtime = await Effect.runPromise(
      makeRuntime({
        owner: fixture.owner,
        executor: {
          execute: () =>
            Deferred.succeed(started, undefined).pipe(
              Effect.andThen(Effect.never),
              Effect.ensuring(
                Effect.sync(() => {
                  cleanupEvents.push(event.getStore());
                }),
              ),
            ),
        },
        wake: { recompute: () => Effect.void },
        isAlive: () => Effect.succeed(true),
      }),
    );
    await Effect.runPromise(
      runtime.ingest({
        jobId: "job-event-owned-cancel",
        queue: "work",
        lane: "maintenance",
        priority: 0,
        payload: { operation: "opaque" },
        state: "queued",
      }),
    );
    const tick = event.run("alarm", () => Effect.runPromise(runtime.tick()));
    await Effect.runPromise(Deferred.await(started));
    const cancellation = await event.run("cancel request", () =>
      Effect.runPromise(
        runtime.cancel({
          jobId: "job-event-owned-cancel",
          cancellationId: "cancel-event-owned",
        }),
      ),
    );

    expect(cancellation).toMatchObject({ status: "recorded" });
    expect(await tick).toMatchObject({
      status: "settled",
      job: { state: "settled", outcome: "cancelled" },
    });
    expect(cleanupEvents).toEqual(["alarm"]);
  } finally {
    fixture.close();
  }
});

it("frees an aborted tick at once and settles its claim in a later tick, never in the aborting event", async () => {
  // A new alarm reclaims a stale pass's lease and aborts it without waiting.
  // The aborted tick must not wait on the execution's cleanup, which may
  // never finish, and must not settle anything in the event that aborted it.
  const event = new AsyncLocalStorage<HostEvent>();
  const fixture = createSqliteOwnerFixture();
  try {
    const started = await Effect.runPromise(Deferred.make<undefined>());
    const cleanupEvents: (HostEvent | undefined)[] = [];
    const livenessEvents: (HostEvent | undefined)[] = [];
    let alive = true;
    const runtime = await Effect.runPromise(
      makeRuntime({
        owner: fixture.owner,
        executor: {
          execute: () =>
            Deferred.succeed(started, undefined).pipe(
              Effect.andThen(Effect.never),
              Effect.ensuring(
                Effect.sync(() => {
                  cleanupEvents.push(event.getStore());
                }).pipe(Effect.andThen(Effect.never)),
              ),
            ),
        },
        wake: { recompute: () => Effect.void },
        isAlive: () =>
          Effect.sync(() => {
            livenessEvents.push(event.getStore());
            return alive;
          }),
      }),
    );
    await Effect.runPromise(
      runtime.ingest({
        jobId: "job-aborted-tick",
        queue: "work",
        lane: "maintenance",
        priority: 0,
        payload: { operation: "opaque" },
        state: "queued",
      }),
    );
    const controller = new AbortController();
    void event.run("alarm", () =>
      Effect.runPromise(runtime.tick(), { signal: controller.signal }),
    );
    await Effect.runPromise(Deferred.await(started));
    event.run("lease reclaim", () => {
      controller.abort();
    });

    const stillRunning = await Effect.runPromise(
      runtime.read("job-aborted-tick"),
    );
    expect(stillRunning).toMatchObject({
      status: "found",
      job: { state: "running" },
    });
    alive = false;
    const next = await event.run("next alarm", () =>
      Effect.runPromise(runtime.tick()),
    );

    expect(next).toMatchObject({
      status: "settled",
      job: { jobId: "job-aborted-tick", state: "settled" },
    });
    // The execution's cleanup starts where the abort interrupts it; the
    // claim's settlement belongs to the tick that recovers it.
    expect(cleanupEvents).toEqual(["lease reclaim"]);
    expect(livenessEvents).toEqual(["next alarm"]);
  } finally {
    fixture.close();
  }
});

it("stops a refused lane's execution in the event running its tick, not in the refusing request", async () => {
  const event = new AsyncLocalStorage<HostEvent>();
  const fixture = createSqliteOwnerFixture();
  try {
    const started = await Effect.runPromise(Deferred.make<undefined>());
    const cleanupEvents: (HostEvent | undefined)[] = [];
    const runtime = await Effect.runPromise(
      makeRuntime({
        owner: fixture.owner,
        executor: {
          execute: () =>
            Deferred.succeed(started, undefined).pipe(
              Effect.andThen(Effect.never),
              Effect.ensuring(
                Effect.sync(() => {
                  cleanupEvents.push(event.getStore());
                }),
              ),
            ),
        },
        wake: { recompute: () => Effect.void },
        isAlive: () => Effect.succeed(true),
      }),
    );
    await Effect.runPromise(
      runtime.ingest({
        jobId: "job-event-owned-refusal",
        queue: "work",
        lane: "refused-lane",
        priority: 0,
        payload: { operation: "opaque" },
        state: "queued",
      }),
    );
    const tick = event.run("alarm", () => Effect.runPromise(runtime.tick()));
    await Effect.runPromise(Deferred.await(started));
    const refusal = await event.run("lane failure", () =>
      Effect.runPromise(
        runtime.failLane({ lane: "refused-lane", reason: "access_changed" }),
      ),
    );

    expect(refusal).toEqual({ settled: 1, more: false });
    expect(await tick).toMatchObject({
      status: "settled",
      job: { state: "settled", outcome: "failed" },
    });
    expect(cleanupEvents).toEqual(["alarm"]);
  } finally {
    fixture.close();
  }
});
