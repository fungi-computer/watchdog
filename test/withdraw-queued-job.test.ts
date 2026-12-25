import * as Effect from "effect/Effect";
import { expect, it } from "vitest";

import {
  makeRuntime,
  type WatchdogQueuedJob,
  type WatchdogRuntimeEffect,
} from "../src/effect.js";
import { createSqliteOwnerFixture } from "./sqlite-owner.fixture.js";

const job = (jobId: string) =>
  ({
    jobId,
    queue: "chat",
    lane: "interactive",
    priority: 0,
    payload: { message: jobId },
    state: "queued",
  }) as const satisfies WatchdogQueuedJob;

it("takes back a waiting job only, and the same job can wait again", async () => {
  const fixture = createSqliteOwnerFixture();
  const executed: string[] = [];
  try {
    const runtime: WatchdogRuntimeEffect = await Effect.runPromise(
      makeRuntime({
        owner: fixture.owner,
        executor: {
          execute: ({ jobId }) =>
            Effect.sync(() => {
              executed.push(jobId);
              // The running job is no longer waiting.
              expect(
                fixture.owner.transactionSync(() =>
                  runtime.transactional.withdrawQueuedJob(jobId),
                ),
              ).toBe(false);
              return { kind: "completed" as const };
            }),
        },
        wake: { recompute: () => Effect.void },
        isAlive: () => Effect.succeed(true),
      }),
    );
    const withdraw = (jobId: string) =>
      fixture.owner.transactionSync(() =>
        runtime.transactional.withdrawQueuedJob(jobId),
      );
    for (const id of ["first", "second", "third"])
      await Effect.runPromise(runtime.ingest(job(id)));

    expect(withdraw("second")).toBe(true);
    expect(withdraw("second")).toBe(false);
    expect(withdraw("unknown")).toBe(false);
    await Effect.runPromise(runtime.tick());
    await Effect.runPromise(runtime.tick());
    expect(executed).toEqual(["first", "third"]);

    await Effect.runPromise(runtime.ingest(job("second")));
    await Effect.runPromise(
      runtime.cancel({ jobId: "second", cancellationId: "stop" }),
    );
    expect(withdraw("second")).toBe(false);
  } finally {
    fixture.close();
  }
});
