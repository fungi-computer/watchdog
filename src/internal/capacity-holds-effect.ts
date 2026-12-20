import * as Effect from "effect/Effect";
import type { DurableWake } from "../cloudflare-types.js";
import {
  CapacityHoldError,
  type CapacityHold,
  type CapacityHoldOptions,
  type CapacityHoldOutcome,
  type CapacityHoldRequest,
  type CapacityHoldResult,
  type CapacityHoldsRuntime,
} from "./capacity-holds.js";
import { openSqliteCapacityHolds } from "./capacity-holds-sqlite.js";
import { runWatchdogPromise } from "./promise-watchdog-host.js";
import type { WatchdogSqliteOwner } from "../effect.js";

/** Effect operations retain the same typed capacity error on every boundary. */
export type CapacityHoldsRuntimeEffect = Readonly<{
  /** Admit or queue an identity, preserving replay and FIFO semantics. */
  request: (
    request: CapacityHoldRequest,
  ) => Effect.Effect<CapacityHoldResult, CapacityHoldError>;
  /** Observe the durable lifecycle without mutation. */
  read: (
    id: string,
  ) => Effect.Effect<
    CapacityHoldResult | { status: "missing" },
    CapacityHoldError
  >;
  /** Accept one token-fenced terminal release and refill capacity. */
  release: (
    hold: CapacityHold,
    outcome: Exclude<CapacityHoldOutcome, "withdrawn">,
  ) => Effect.Effect<boolean, CapacityHoldError>;
  /** Withdraw only a queued identity. */
  withdraw: (id: string) => Effect.Effect<boolean, CapacityHoldError>;
  /** Retire a terminal identity only after its producer closes replay. */
  forgetReleased: (id: string) => Effect.Effect<boolean, CapacityHoldError>;
  /** Read the next durable admission, liveness or retention deadline. */
  next: Effect.Effect<DurableWake | null, CapacityHoldError>;
  /** Recover dead holders and deliver every pending admission wake. */
  drain: Effect.Effect<void, CapacityHoldError>;
}>;
/** Effect-native host ports for owner-local admission. */
export type EffectCapacityHoldOptions = Omit<
  CapacityHoldOptions,
  "isAlive" | "onAdmitted" | "arm"
> &
  Readonly<{
    owner: WatchdogSqliteOwner;
    /** Probe the current token; deadline abort interrupts the Effect and runs finalizers. */
    isAlive: (
      hold: CapacityHold,
      signal: AbortSignal,
    ) => Effect.Effect<boolean, CapacityHoldError>;
    /** Enqueue an idempotent wake, fenced by the admission token. */
    onAdmitted: (hold: CapacityHold) => Effect.Effect<void, CapacityHoldError>;
    /** Persist an independent wake before a capacity mutation. */
    arm: (due: number) => Effect.Effect<void, CapacityHoldError>;
  }>;
function lift<A>(
  operation: () => Promise<A>,
): Effect.Effect<A, CapacityHoldError> {
  return Effect.tryPromise({
    try: operation,
    catch: (cause) =>
      cause instanceof CapacityHoldError
        ? cause
        : new CapacityHoldError("store", cause),
  });
}
/** Adapt any native owner (including D1/PostgreSQL) to Effect operations. */
export function capacityHoldsEffect(
  runtime: CapacityHoldsRuntime,
): CapacityHoldsRuntimeEffect {
  return {
    request: (input) => lift(() => runtime.request(input)),
    read: (id) => lift(() => runtime.read(id)),
    release: (hold, outcome) => lift(() => runtime.release(hold, outcome)),
    withdraw: (id) => lift(() => runtime.withdraw(id)),
    forgetReleased: (id) => lift(() => runtime.forgetReleased(id)),
    next: lift(() => Promise.resolve(runtime.next())),
    drain: lift(() => runtime.drain()),
  };
}
/** Construct owner-local admission with Effect-native host callbacks. */
export function makeCapacityHolds(
  options: EffectCapacityHoldOptions,
): Effect.Effect<CapacityHoldsRuntimeEffect, CapacityHoldError> {
  return lift(() =>
    openSqliteCapacityHolds({
      ...options,
      isAlive: (hold, signal) =>
        runWatchdogPromise(options.isAlive(hold, signal), signal),
      onAdmitted: (hold) => runWatchdogPromise(options.onAdmitted(hold)),
      arm: (due) => runWatchdogPromise(options.arm(due)),
    }),
  ).pipe(Effect.map(capacityHoldsEffect));
}
