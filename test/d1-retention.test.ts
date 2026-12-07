import { DatabaseSync } from "node:sqlite";
import { expect, it } from "vitest";
import { purgeD1SettledJobs, watchdogD1Schema } from "../src/d1.js";

it("bounds eligible settled jobs after filtering live producer references", () => {
  const db = new DatabaseSync(":memory:");
  try {
    for (const sql of watchdogD1Schema) db.exec(sql);
    // Live references deliberately lead the producer inventory. They must
    // neither be removed nor consume the settled-row collection budget.
    db.exec(`INSERT INTO watchdog_jobs(job_id,queue_name,lane,priority,payload_json,state)
      VALUES('live','retired','proof',0,'{}','queued');
      WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<1000)
      INSERT INTO watchdog_jobs(job_id,queue_name,lane,priority,payload_json,state,outcome)
        SELECT printf('settled:%04d',i),'retired','proof',0,'{}','settled','completed' FROM n;`);
    const source = {
      text: "SELECT job_id FROM watchdog_jobs WHERE queue_name=?1 ORDER BY sequence",
      values: ["retired"],
    };
    const collect = () => {
      db.exec("BEGIN");
      try {
        for (const statement of purgeD1SettledJobs(source, 1000))
          db.prepare(statement.text).run(
            Object.fromEntries(
              statement.values.map((value, i) => [`?${String(i + 1)}`, value]),
            ),
          );
        db.exec("COMMIT");
      } catch (cause) {
        db.exec("ROLLBACK");
        throw cause;
      }
    };
    collect();
    expect(
      db
        .prepare(
          "SELECT COUNT(*) AS remaining FROM watchdog_jobs WHERE state='settled'",
        )
        .get(),
    ).toEqual({ remaining: 1 });
    collect();
    expect(db.prepare("SELECT job_id,state FROM watchdog_jobs").all()).toEqual([
      { job_id: "live", state: "queued" },
    ]);
  } finally {
    db.close();
  }
});
