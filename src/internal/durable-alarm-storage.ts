import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Result from "effect/Result";
import type { DurableWakeStorage } from "../cloudflare-types.js";
import type { DurableWakesEffectOptions } from "./durable-wakes.js";
import { WatchdogError } from "./watchdog-error.js";

/** Retain the original native platform failure behind its typed category. */
export const durableWakeFailure = (cause: unknown): WatchdogError =>
  cause instanceof WatchdogError
    ? cause
    : new WatchdogError("wake_unavailable", cause);
const call = <A>(body: () => Promise<A>): Effect.Effect<A, WatchdogError> =>
  Effect.tryPromise({ try: body, catch: durableWakeFailure });

/**
 * Adapt native Durable Object alarm transactions for the Effect arbiter.
 * A failed body rolls back SQL and alarm intent, retaining its typed Cause.
 * The native transaction must finish before interruption can leave this scope.
 */
export function fromDurableObjectAlarm(
  storage: DurableWakeStorage,
): DurableWakesEffectOptions["storage"] {
  return {
    getAlarm: call(() => storage.getAlarm()),
    setAlarm: (due) => call(() => storage.setAlarm(due)),
    deleteAlarm: call(() => storage.deleteAlarm()),
    transaction: <A, E>(
      body: Effect.Effect<A, E>,
    ): Effect.Effect<A, E | WatchdogError> =>
      Effect.gen(function* () {
        let bodyCause: Cause.Cause<E> | undefined;
        const abort = new Error("Abort durable alarm transaction");
        const outcome = yield* Effect.result(
          call(() =>
            storage.transaction(async () => {
              const exit = await Effect.runPromiseExit(body);
              bodyCause = Exit.isFailure(exit) ? exit.cause : undefined;
              if (Exit.isFailure(exit)) throw abort;
              return exit.value;
            }),
          ),
        );
        if (bodyCause !== undefined) {
          if (Result.isFailure(outcome) && outcome.failure.underlying !== abort)
            return yield* Effect.fail(
              new WatchdogError(
                "wake_unavailable",
                new AggregateError(
                  [bodyCause, outcome.failure],
                  "Durable transaction rollback failed",
                ),
              ),
            );
          return yield* Effect.failCause(bodyCause);
        }
        if (Result.isFailure(outcome))
          return yield* Effect.fail(outcome.failure);
        return outcome.success;
      }).pipe(Effect.uninterruptible),
  };
}
