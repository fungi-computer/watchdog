import { DatabaseSync } from "node:sqlite";
import { expect, it } from "vitest";

import { wellFormedSql } from "../src/cloudflare.js";
import { fromNodeSqlite } from "../src/node-sqlite.js";

it("replaces only half an emoji in bound text", () => {
  const bound: unknown[][] = [];
  const bytes = new Uint8Array([0xd8, 0x3c]).buffer;
  const sql = wellFormedSql({
    exec: (_statement, ...bindings) => {
      bound.push(bindings);
    },
  });
  sql.exec("?", "cut \ud83c", "\udf44 cut", "whole 🍄", 1, null, bytes);
  // Inside JSON the half is already an escape, which is ordinary text.
  sql.exec("?", JSON.stringify("cut \ud83c"));
  expect(bound).toEqual([
    ["cut \ufffd", "\ufffd cut", "whole 🍄", 1, null, bytes],
    [String.raw`"cut \ud83c"`],
  ]);
  expect(bound[0]?.[5]).toBe(bytes);
});

it("returns the native cursor", () => {
  const database = new DatabaseSync(":memory:");
  const sql = wellFormedSql(fromNodeSqlite(database).sql);
  expect(sql.exec("SELECT ? AS text", "cut \ud83c").one()).toEqual({
    text: "cut \ufffd",
  });
  database.close();
});
