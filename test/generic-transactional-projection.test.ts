import * as Effect from "effect/Effect";
import { expect, it } from "vitest";

import {
  makeRuntime,
  type WatchdogQueuedJob,
  type WatchdogRuntimeEffect,
} from "../src/effect.js";
import { createSqliteOwnerFixture } from "./sqlite-owner.fixture.js";

const job: WatchdogQueuedJob = {
  jobId: "job-projection-1",
  queue: "arbitrary-queue",
  lane: "arbitrary-lane",
  priority: 0,
  payload: { opaque: ["value", 7] },
  state: "queued",
};

it.each([0, 1_000])(
  "reads the exact job lifecycle and deadline %i inside the owner transaction",
  async (notBefore) => {
    const fixture = createSqliteOwnerFixture();
    let refuseSettlement = true;
    let runningJob: ReturnType<
      WatchdogRuntimeEffect["transactional"]["readJob"]
    >;
    try {
      const runtime: WatchdogRuntimeEffect = await Effect.runPromise(
        makeRuntime({
          owner: fixture.owner,
          executor: {
            execute: () =>
              Effect.sync(() => {
                runningJob = runtime.transactional.readJob(job.jobId);
                return { kind: "completed" as const };
              }),
          },
          isAlive: () => Effect.succeed(true),
          wake: { recompute: () => Effect.void },
          project: ({ settled }) => {
            if (settled !== undefined && refuseSettlement)
              throw new Error("projection unavailable");
          },
        }),
      );
      expect(runtime.transactional.readJob(job.jobId)).toBeUndefined();
      fixture.owner.transactionSync(() => {
        runtime.transactional.enqueueAcceptedJob(
          notBefore === 0 ? job : { ...job, notBefore },
        );
        expect(runtime.transactional.readJob(job.jobId)).toEqual({
          state: "queued",
          notBefore,
        });
      });
      const first = await Effect.runPromiseExit(runtime.tick());
      expect(first._tag).toBe("Failure");
      expect(runningJob).toEqual({ state: "running", notBefore });
      expect(runtime.transactional.readJob(job.jobId)).toEqual({
        state: "completing",
        notBefore,
      });
      refuseSettlement = false;
      await Effect.runPromise(runtime.tick());
      expect(runtime.transactional.readJob(job.jobId)).toEqual({
        state: "settled",
        notBefore,
      });
    } finally {
      fixture.close();
    }
  },
);

it("keeps owner-atomic ingest and cancellation generic and idempotent", async () => {
  const fixture = createSqliteOwnerFixture();
  try {
    const runtime = await Effect.runPromise(
      makeRuntime({
        owner: fixture.owner,
        executor: {
          execute: () => Effect.succeed({ kind: "completed" as const }),
        },
        isAlive: () => Effect.succeed(true),
        wake: { recompute: () => Effect.void },
      }),
    );
    const intent = { jobId: job.jobId, cancellationId: "cancel-1" };
    const result = fixture.owner.transactionSync(() => {
      runtime.transactional.enqueueAcceptedJob(job);
      runtime.transactional.enqueueAcceptedJob(job);
      const head = runtime.transactional.readQueueHead(job.queue);
      return {
        head,
        first: runtime.transactional.recordCancellationIntent(intent),
        replay: runtime.transactional.recordCancellationIntent(intent),
        conflict: runtime.transactional.recordCancellationIntent({
          jobId: job.jobId,
          cancellationId: "cancel-2",
        }),
        missing: runtime.transactional.recordCancellationIntent({
          jobId: "missing-job",
          cancellationId: "cancel-3",
        }),
      };
    });

    expect(result).toEqual({
      head: {
        state: "queued",
        jobId: job.jobId,
        cancellationRequested: false,
      },
      first: { status: "recorded", intent },
      replay: { status: "replayed", intent },
      conflict: { status: "conflict" },
      missing: { status: "missing" },
    });
    await expect(Effect.runPromise(runtime.read(job.jobId))).resolves.toEqual({
      status: "found",
      job,
      cancellation: { status: "present", cancellation: intent },
    });
  } finally {
    fixture.close();
  }
});

it("defers queued work that is due without charging an attempt, and leaves later deadlines alone", async () => {
  const fixture = createSqliteOwnerFixture();
  try {
    const runtime = await Effect.runPromise(
      makeRuntime({
        owner: fixture.owner,
        executor: {
          execute: () => Effect.succeed({ kind: "completed" as const }),
        },
        isAlive: () => Effect.succeed(true),
        wake: { recompute: () => Effect.void },
      }),
    );
    const { transactional } = runtime;
    fixture.owner.transactionSync(() => {
      transactional.enqueueAcceptedJob({
        ...job,
        jobId: "due",
        notBefore: 100,
      });
      transactional.enqueueAcceptedJob({
        ...job,
        jobId: "later",
        notBefore: 9_000,
      });
    });
    expect(transactional.deferQueuedJob("due", 1_000, 5_000)).toBe(true);
    expect(transactional.readJob("due")).toEqual({
      state: "queued",
      notBefore: 5_000,
    });
    // Already deferred, and already waiting past `until`: neither moves.
    expect(transactional.deferQueuedJob("due", 1_000, 5_000)).toBe(false);
    expect(transactional.deferQueuedJob("later", 1_000, 5_000)).toBe(false);
    expect(transactional.readJob("later")?.notBefore).toBe(9_000);
    // Expediting brings it back without a charged attempt.
    expect(transactional.expediteQueuedJob("due", 1_000)).toBe(true);
    expect(transactional.readJob("due")?.notBefore).toBe(1_000);
    // Promoting a queue makes its jobs due and raises their priority; a
    // second promotion has nothing left to change.
    expect(transactional.promoteQueue(job.queue, 50, 500)).toBe(true);
    expect(transactional.readJob("later")?.notBefore).toBe(500);
    expect(transactional.promoteQueue(job.queue, 50, 500)).toBe(false);
    expect(transactional.promoteQueue("other-queue", 50, 500)).toBe(false);
    // Mixed priorities: those below the target collapse onto it, in sequence
    // order; one already above keeps its higher priority.
    const priorities = () =>
      fixture.owner.sql
        .exec("SELECT job_id, priority FROM watchdog_jobs ORDER BY sequence")
        .toArray();
    fixture.owner.transactionSync(() => {
      transactional.enqueueAcceptedJob({
        ...job,
        jobId: "low",
        priority: -3,
        notBefore: 9_000,
      });
      transactional.enqueueAcceptedJob({
        ...job,
        jobId: "high",
        priority: 80,
        notBefore: 9_000,
      });
    });
    expect(transactional.promoteQueue(job.queue, 60, 500)).toBe(true);
    expect(priorities()).toEqual([
      { job_id: "due", priority: 60 },
      { job_id: "later", priority: 60 },
      { job_id: "low", priority: 60 },
      { job_id: "high", priority: 80 },
    ]);
  } finally {
    fixture.close();
  }
});
