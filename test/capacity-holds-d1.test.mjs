import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { resolve } from "node:path";
import { getPlatformProxy } from "wrangler";
import { afterAll, beforeAll, describe } from "vitest";
import { capacityHoldsD1Schema, createD1CapacityHolds } from "../src/d1.js";
import { capacityHoldLaws } from "./capacity-holds-laws.fixture.js";

let proxy;
let directory;
beforeAll(async () => {
  const scratch = resolve("../../.botanical/watchdog-holds");
  mkdirSync(scratch, { recursive: true });
  directory = mkdtempSync(`${scratch}/d1-`);
  proxy = await getPlatformProxy({
    configPath: "test/capacity-holds.wrangler.jsonc",
    persist: { path: directory },
  });
  for (const statement of capacityHoldsD1Schema)
    await proxy.env.DB.prepare(statement).run();
});
afterAll(async () => {
  await proxy?.dispose();
  if (directory !== undefined)
    rmSync(directory, { recursive: true, force: true });
});
describe("D1 capacity laws", () => {
  capacityHoldLaws((key) => {
    const database = proxy?.env.DB;
    if (database === undefined) throw new Error("D1 fixture not started");
    return Promise.resolve({
      open: (options) =>
        Promise.resolve(createD1CapacityHolds({ ...options, database })),
      // Every D1 call crosses into workerd, so all reads share one answer.
      openSnapshot: (options) => {
        let answer;
        const once = {
          prepare: (text) => ({
            bind: (...values) => ({
              all: () =>
                (answer ??= database
                  .prepare(text)
                  .bind(...values)
                  .all()),
            }),
          }),
        };
        return Promise.resolve(
          createD1CapacityHolds({ ...options, database: once }),
        );
      },
      failLedgerWrites: async () => {
        await database
          .prepare(
            `CREATE TRIGGER reject_holds_rollback BEFORE UPDATE ON watchdog_capacity_holds WHEN OLD.budget_key='${key}' BEGIN SELECT RAISE(FAIL, 'rollback unavailable'); END`,
          )
          .run();
      },
      close: () => Promise.resolve(),
    });
  });
});
