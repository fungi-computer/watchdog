import * as Effect from "effect/Effect";
import * as Predicate from "effect/Predicate";
import type { DurableWakesOptions } from "./cloudflare-types.js";
import type { WatchdogSqliteValue } from "./effect.js";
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

const wellFormed = (value: WatchdogSqliteValue): WatchdogSqliteValue =>
  Predicate.isString(value) ? value.toWellFormed() : value;

/** A Durable Object's SQL, as far as `wellFormedSql` uses it. */
export type WellFormedSql<Cursor> = Readonly<{
  /** Run one statement with its bindings. */
  exec: (statement: string, ...bindings: WatchdogSqliteValue[]) => Cursor;
}>;

/**
 * A Durable Object's SQL with half an emoji (a lone surrogate, left when text
 * is cut in the middle) replaced by U+FFFD in every bound text. celld refuses
 * the whole statement for such text; workerd stores replacement characters.
 * Whole text is passed on unchanged, and so is an escape inside JSON.
 */
export function wellFormedSql<Cursor>(
  sql: WellFormedSql<Cursor>,
): WellFormedSql<Cursor> {
  return {
    exec: (statement, ...bindings) =>
      sql.exec(statement, ...bindings.map(wellFormed)),
  };
}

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
