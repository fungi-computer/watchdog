import * as Effect from "effect/Effect";
import type { DurableWakesOptions } from "./cloudflare-types.js";
import { DurableWakesEffect } from "./internal/durable-wakes.js";
import { runWatchdogPromise } from "./internal/promise-watchdog-host.js";
import type { WatchdogError } from "./internal/watchdog-error.js";
import {
  durableWakeFailure,
  fromDurableObjectAlarm,
} from "./internal/durable-alarm-storage.js";
export type {
  DurableWake,
  DurableWakeStorage,
  DurableWakeSource,
  DurableWakesOptions,
} from "./cloudflare-types.js";

const call = <A>(body: () => Promise<A>): Effect.Effect<A, WatchdogError> =>
  Effect.tryPromise({ try: body, catch: durableWakeFailure });
const local = <A>(body: () => A): Effect.Effect<A, WatchdogError> =>
  Effect.try({ try: body, catch: durableWakeFailure });

/**
 * Native Durable Object adapter over the canonical Effect alarm arbiter.
 * Sources retain due decisions, durable claims, retries and idempotency;
 * native alarms can deliver again after a restart or failure.
 */
export class DurableWakes {
  readonly #core: DurableWakesEffect;
  constructor(options: DurableWakesOptions) {
    this.#core = new DurableWakesEffect({
      storage: fromDurableObjectAlarm(options.storage),
      sources: options.sources.map((source) => ({
        next: call(() => Promise.resolve(source.next())),
        drain: call(() => source.drain()),
      })),
      recover: call(() => options.recover?.() ?? Promise.resolve()),
      report: (wake) => local(() => options.report?.(wake)),
    });
  }
  /**
   * Commit local authority and its recovery deadline atomically.
   * Omit `due` for a next-millisecond wake; an earlier native wake stays armed.
   */
  commit<A>(body: () => A, due?: number): Promise<A> {
    return runWatchdogPromise(
      this.#core.commit(
        Effect.try({
          try: body,
          catch: (cause) =>
            cause instanceof Error ? cause : durableWakeFailure(cause),
        }),
        due,
      ),
    );
  }
  /** Bring a wake forward; null reconciles all remaining obligations. */
  poke(due: number | null): Promise<void> {
    return runWatchdogPromise(this.#core.poke(due));
  }
  /** Repair from durable state without postponing earlier committed intent. */
  repair(): Promise<void> {
    return runWatchdogPromise(this.#core.repair());
  }
  /** Join concurrent deliveries, drain each owner, and repair even after failure. */
  fire(): Promise<void> {
    return runWatchdogPromise(this.#core.fire());
  }
}
