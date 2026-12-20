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
}, 30000);
afterAll(async () => {
  await proxy?.dispose();
  if (directory !== undefined)
    rmSync(directory, { recursive: true, force: true });
});
describe("D1 capacity laws", () => {
  capacityHoldLaws(async () => {
    const database = proxy?.env.DB;
    if (database === undefined) throw new Error("D1 fixture not started");
    await database.exec("DROP TABLE IF EXISTS watchdog_capacity_holds");
    for (const statement of capacityHoldsD1Schema)
      await database.prepare(statement).run();
    return {
      open: (options) =>
        Promise.resolve(createD1CapacityHolds({ ...options, database })),
      failLedgerWrites: async () => {
        await database
          .prepare(
            "CREATE TRIGGER reject_holds_rollback BEFORE UPDATE ON watchdog_capacity_holds BEGIN SELECT RAISE(FAIL, 'rollback unavailable'); END",
          )
          .run();
      },
      close: () => Promise.resolve(),
    };
  });
});
