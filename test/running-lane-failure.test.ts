import { DatabaseSync } from "node:sqlite";
import * as Schema from "effect/Schema";
import { expect, it } from "vitest";
import { Watchdog, type WatchdogExecutor } from "../src/index.js";
import { fromNodeSqlite } from "../src/node-sqlite.js";
import { createAsyncRuntime } from "../src/internal/async-runtime.js";
import { schemaStatements } from "../src/internal/async-sql.js";

const rows = Schema.decodeUnknownSync(
  Schema.Array(
    Schema.Record(
      Schema.String,
      Schema.Union([Schema.String, Schema.Number, Schema.Null]),
    ),
  ),
);

it.each(["native", "async"] as const)(
  "%s running-only failure preserves queued and completing work and fences late results",
  async (host) => {
    const db = new DatabaseSync(":memory:");
    const owner = fromNodeSqlite(db);
    if (host === "async")
      for (const statement of schemaStatements(false)) db.exec(statement);
    const open = async (execute: WatchdogExecutor) => {
      const options = { execute, wake: { recompute: () => Promise.resolve() } };
      return host === "native"
        ? Watchdog.make({
            ...options,
            owner,
            isAlive: () => Promise.resolve(false),
          })
        : createAsyncRuntime(
            {
              dialect: "sqlite",
              shared: db,
              query: (statement) =>
                Promise.resolve(
                  rows(
                    db
                      .prepare(statement.text.replace(/\$(\d+)/gu, "?$1"))
                      .all(...statement.values),
                  ),
                ),
            },
            options,
          );
    };
    let enteredResolve: () => void = () => undefined;
    let heldResolve: () => void = () => undefined;
    const entered = new Promise<void>((resolve) => {
      enteredResolve = resolve;
    });
    const held = new Promise<void>((resolve) => {
      heldResolve = resolve;
    });
    let ticking: Promise<unknown> | undefined;
    try {
      const first = await open(async () => {
        enteredResolve();
        await held;
        return { kind: "completed" };
      });
      for (const jobId of [
        "running",
        "queued",
        "completing",
        "kept",
        "other-lane",
      ])
        await first.ingest({
          jobId,
          queue: jobId,
          lane: jobId === "other-lane" ? "other" : "default",
          priority: 0,
          payload: null,
          state: "queued",
        });
      ticking = first.tick();
      // Observe rejection immediately: an old actor's late result is expected to lose its claim.
      const outcome = ticking.then(
        (value) => ({ value }),
        (error: unknown) => ({ error }),
      );
      await entered;
      // Seed a retained execution decision while the real claim is held.
      db.exec(
        "UPDATE watchdog_jobs SET state='completing',outcome='completed',claim_token='decided' WHERE job_id='completing'",
      );
      // Another claim of the same lane, which its owner chose to keep.
      db.exec(
        `UPDATE watchdog_jobs SET state='running',claim_token='kept'${host === "async" ? ",lease_until=1" : ""} WHERE job_id='kept'`,
      );
      const reopened = await open(() => {
        throw new Error("Failure must not execute work");
      });
      await expect(
        reopened.failLane({
          lane: "default",
          state: "running",
          except: ["kept"],
          reason: "The Agent restarted mid-task. Ask it to continue.",
        }),
      ).resolves.toEqual({ settled: 1, more: false });
      await expect(reopened.read("kept")).resolves.toMatchObject({
        job: { state: "running" },
      });
      await expect(reopened.read("running")).resolves.toMatchObject({
        job: {
          state: "settled",
          outcome: "failed",
          failureReason: "The Agent restarted mid-task. Ask it to continue.",
        },
      });
      await expect(reopened.read("queued")).resolves.toMatchObject({
        job: { state: "queued" },
      });
      await expect(reopened.read("completing")).resolves.toMatchObject({
        job: { state: "completing", outcome: "completed" },
      });
      await expect(reopened.read("other-lane")).resolves.toMatchObject({
        job: { state: "queued" },
      });
      heldResolve();
      await outcome;
      await expect(reopened.read("running")).resolves.toMatchObject({
        job: { state: "settled", outcome: "failed" },
      });
      // The unfiltered public operation retains its existing lane-wide semantics.
      await reopened.failLane({ lane: "default", reason: "Lane closed" });
      await expect(reopened.read("queued")).resolves.toMatchObject({
        job: { state: "settled", outcome: "failed" },
      });
    } finally {
      heldResolve();
      await ticking?.then(
        () => undefined,
        () => undefined,
      );
      db.close();
    }
  },
);
