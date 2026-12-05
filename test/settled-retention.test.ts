import * as Effect from "effect/Effect";
import { expect, it } from "vitest";
import { makeRuntime } from "../src/effect.js";
import { pruneSettledJobs } from "../src/index.js";
import { createSqliteOwnerFixture } from "./sqlite-owner.fixture.js";

it("keeps live jobs, unconsumed settlements and other lanes while pruning a consumed prefix", async () => {
  const fixture = createSqliteOwnerFixture();
  try {
    const runtime = await Effect.runPromise(
      makeRuntime({
        owner: fixture.owner,
        executor: {
          execute: () => Effect.succeed({ kind: "completed" as const }),
        },
        isAlive: () => Effect.succeed(false),
        wake: { recompute: () => Effect.void },
      }),
    );
    for (let i = 1; i <= 5; i++) {
      await Effect.runPromise(
        runtime.ingest({
          jobId: `retention-${String(i)}`,
          queue: `queue-${String(i)}`,
          lane: i === 4 ? "post" : "default",
          priority: 0,
          payload: {},
          state: "queued",
        }),
      );
      if (i < 5) await Effect.runPromise(runtime.tick());
    }
    expect(
      pruneSettledJobs(fixture.owner, {
        lane: "default",
        throughSequence: 2,
        limit: 1,
      }),
    ).toBe(1);
    expect(
      pruneSettledJobs(fixture.owner, { lane: "default", throughSequence: 2 }),
    ).toBe(1);
    expect(await Effect.runPromise(runtime.read("retention-1"))).toEqual({
      status: "missing",
    });
    for (const id of [3, 4, 5])
      expect(
        await Effect.runPromise(runtime.read(`retention-${String(id)}`)),
      ).toMatchObject({ status: "found" });
    expect(() =>
      pruneSettledJobs(fixture.owner, {
        lane: "default",
        throughSequence: 5,
        limit: 501,
      }),
    ).toThrow();
  } finally {
    fixture.close();
  }
});
