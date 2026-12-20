import * as Schema from "effect/Schema";
import type { WatchdogSqliteOwner } from "../effect.js";
import {
  CapacityHoldError,
  capacityHoldsSchema,
  createCapacityHolds,
  type CapacityHoldOptions,
  type CapacityHoldsRuntime,
} from "./capacity-holds.js";

const rows = /* @__PURE__ */ (() =>
  Schema.decodeUnknownSync(
    Schema.Array(
      Schema.Record(
        Schema.String,
        Schema.Union([Schema.String, Schema.Number, Schema.Null]),
      ),
    ),
  ))();

/** Open additive owner-local tables, leaving existing Watchdog jobs untouched. */
export function openSqliteCapacityHolds(
  options: CapacityHoldOptions & Readonly<{ owner: WatchdogSqliteOwner }>,
): Promise<CapacityHoldsRuntime> {
  return Promise.resolve().then(() => {
    try {
      options.owner.transactionSync(() => {
        for (const statement of capacityHoldsSchema)
          options.owner.sql.exec(statement);
      });
    } catch (cause) {
      throw new CapacityHoldError("store", cause);
    }
    return createCapacityHolds(
      {
        dialect: "sqlite",
        query: (statement) =>
          Promise.resolve(
            rows(
              options.owner.sql
                .exec(
                  statement.text.replace(/\$(\d+)/gu, "?$1"),
                  ...statement.values,
                )
                .toArray(),
            ),
          ),
      },
      options,
    );
  });
}
