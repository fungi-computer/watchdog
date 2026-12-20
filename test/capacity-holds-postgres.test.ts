import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { resolve } from "node:path";
import { tmpdir } from "node:os";
import { Pool } from "pg";
import { afterAll, beforeAll, describe } from "vitest";
import {
  capacityHoldsPostgresSchema,
  createPostgresCapacityHolds,
} from "../src/postgres.js";
import { capacityHoldLaws } from "./capacity-holds-laws.fixture.js";

const pg = process.env.BOTANICAL_TEST_POSTGRES_ROOT ?? "/";
const bin = resolve(pg, "usr/lib/postgresql/16/bin");
const commandEnvironment = {
  ...process.env,
  PATH: `${bin}:${process.env.PATH ?? ""}`,
};
let directory: string | undefined;
let socketDirectory: string | undefined;
let pool: Pool | undefined;
const errors: Error[] = [];
beforeAll(() => {
  const scratch = resolve("../../.botanical/watchdog-holds");
  mkdirSync(scratch, { recursive: true });
  directory = mkdtempSync(`${scratch}/pg-`);
  execFileSync(
    "initdb",
    [
      "-D",
      `${directory}/data`,
      "-L",
      resolve(pg, "usr/share/postgresql/16"),
      "-U",
      "postgres",
      "--auth=trust",
    ],
    { stdio: "ignore", env: commandEnvironment, timeout: 20000 },
  );
  // Unix sockets must stay short even when CI has a long checkout path.
  socketDirectory = mkdtempSync(resolve(tmpdir(), "watchdog-holds-"));
  const host = socketDirectory;
  execFileSync(
    "pg_ctl",
    [
      "-D",
      `${directory}/data`,
      "-l",
      `${directory}/server.log`,
      "-o",
      `-h '' -k ${host}`,
      "-w",
      "start",
    ],
    { stdio: "ignore", env: commandEnvironment, timeout: 20000 },
  );
  pool = new Pool({ host, user: "postgres", database: "postgres" });
  pool.on("error", (error) => errors.push(error));
}, 30000);
afterAll(async () => {
  try {
    await pool?.end();
    if (
      directory !== undefined &&
      existsSync(`${directory}/data/postmaster.pid`)
    )
      execFileSync(
        "pg_ctl",
        ["-D", `${directory}/data`, "-m", "fast", "-w", "stop"],
        { stdio: "ignore", env: commandEnvironment, timeout: 20000 },
      );
  } finally {
    if (directory !== undefined)
      rmSync(directory, { recursive: true, force: true });
    if (socketDirectory !== undefined)
      rmSync(socketDirectory, { recursive: true, force: true });
  }
  if (errors[0] !== undefined) throw errors[0];
});
describe("PostgreSQL capacity laws", () => {
  capacityHoldLaws(async () => {
    const database = pool;
    if (database === undefined) throw new Error("Postgres fixture not started");
    await database.query("DROP TABLE IF EXISTS watchdog_capacity_holds");
    for (const statement of capacityHoldsPostgresSchema)
      await database.query(statement);
    return {
      open: (options) =>
        Promise.resolve(createPostgresCapacityHolds({ ...options, database })),
      failLedgerWrites: async () => {
        await database.query(`CREATE OR REPLACE FUNCTION reject_holds_rollback() RETURNS trigger LANGUAGE plpgsql AS $$
          BEGIN RAISE EXCEPTION 'rollback unavailable'; END; $$;
          CREATE TRIGGER reject_holds_rollback BEFORE UPDATE ON watchdog_capacity_holds
          FOR EACH ROW EXECUTE FUNCTION reject_holds_rollback()`);
      },
      close: () => Promise.resolve(),
    };
  });
});
