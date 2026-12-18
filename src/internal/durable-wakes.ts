import { backoffDelay } from "@fungi.computer/almanac";
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import type { DurableWake } from "../cloudflare-types.js";
import { WatchdogError } from "./watchdog-error.js";

/** Effect-native ports for one native alarm's storage and domain owners. */
export type DurableWakesEffectOptions = {
  readonly storage: {
    readonly getAlarm: Effect.Effect<number | null, WatchdogError>;
    /** Write an absolute native alarm time. */
    setAlarm(due: number): Effect.Effect<void, WatchdogError>;
    readonly deleteAlarm: Effect.Effect<void, WatchdogError>;
    /** Commit SQL and alarm writes atomically. */
    transaction<A, E>(
      body: Effect.Effect<A, E>,
    ): Effect.Effect<A, E | WatchdogError>;
  };
  readonly sources: readonly {
    readonly next: Effect.Effect<DurableWake | null, WatchdogError>;
    readonly drain: Effect.Effect<void, WatchdogError>;
  }[];
  readonly recover: Effect.Effect<void, WatchdogError>;
  /** Report a selected owner once per activation. */
  report(wake: DurableWake): Effect.Effect<void, WatchdogError>;
};

type Source = DurableWakesEffectOptions["sources"][number];
type Retry = { attempt: number; due: number; unreadable: boolean };
const retryPolicy = { baseMs: 1_000, maxMs: 60_000 };

/** Canonical alarm arbitration; domain owners retain claims and due decisions. */
export class DurableWakesEffect {
  readonly #options: DurableWakesEffectOptions;
  readonly #reported = new Set<string>();
  readonly #retries = new Map<Source, Retry>();
  #joined = false;
  #active: Deferred.Deferred<undefined, WatchdogError> | undefined;
  #intent: Readonly<{ due: number }> | undefined;

  constructor(options: DurableWakesEffectOptions) {
    this.#options = options;
  }

  /** Atomically commit local authority and its recovery intent. */
  commit<A, E>(
    body: Effect.Effect<A, E>,
    due?: number,
  ): Effect.Effect<A, E | WatchdogError> {
    return this.#options.storage.transaction(
      Effect.suspend(() => this.#arm(due ?? Date.now() + 1)).pipe(
        Effect.andThen(body),
      ),
    );
  }

  /** Bring an alarm forward, or reconcile after a contribution disappears. */
  poke(due: number | null): Effect.Effect<void, WatchdogError> {
    return due === null
      ? this.repair()
      : this.#options.storage.transaction(this.#arm(due));
  }

  /** Preserve earlier committed intent; clear the alarm when all owners are empty. */
  repair(): Effect.Effect<void, WatchdogError> {
    return Effect.suspend(() => this.#repair("repair"));
  }

  // Keep the deadline stable when another owner wakes us early. Only a
  // new attempt may advance the backoff, even if drain and next both fail.
  #backoff(source: Source, unreadable: boolean): number {
    const previous = this.#retries.get(source);
    const now = Date.now();
    const attempt = (previous?.attempt ?? 0) + 1;
    const retry =
      previous !== undefined && previous.due > now
        ? { ...previous, unreadable }
        : {
            attempt,
            due: now + backoffDelay(attempt, retryPolicy),
            unreadable,
          };
    this.#retries.set(source, retry);
    return retry.due;
  }

  #inspect(errors: Cause.Cause<WatchdogError>[]) {
    return Effect.gen({ self: this }, function* () {
      let first: DurableWake | null = null;
      let retryAt = Infinity;
      for (const source of this.#options.sources) {
        const retry = this.#retries.get(source);
        if (retry?.unreadable && retry.due > Date.now()) {
          retryAt = Math.min(retryAt, retry.due);
          continue;
        }
        const result = yield* Effect.exit(source.next);
        if (Exit.isFailure(result)) {
          if (!result.cause.reasons.every(Cause.isFailReason))
            return yield* Effect.failCause(result.cause);
          errors.push(result.cause);
          retryAt = Math.min(retryAt, this.#backoff(source, true));
          continue;
        }
        const wake = result.value;
        if (retry?.unreadable || wake === null) this.#retries.delete(source);
        if (wake === null) continue;
        const due = Math.max(wake.due, this.#retries.get(source)?.due ?? 0);
        if (first === null || due < first.due)
          first = { owner: wake.owner, due };
      }
      return { first, retryAt };
    });
  }

  /**
   * `started` is when the pass began. The alarm being delivered was due no
   * later than that; an alarm armed during the pass is later and keeps its
   * immediate intent even after the clock passes it.
   */
  #repair(
    mode: "repair" | "drained" | "failed",
    started?: number,
  ): Effect.Effect<void, WatchdogError> {
    // Joined repairs share this snapshot. An acceptance during recovery
    // remains new until the entire pass finishes, even before indexing.
    const intent = this.#intent;
    return Effect.suspend(() => {
      const errors: Cause.Cause<WatchdogError>[] = [];
      const delivered = started ?? Date.now();
      return this.#options.recover.pipe(
        Effect.andThen(
          this.#options.storage.transaction(
            Effect.gen({ self: this }, function* () {
              const { first, retryAt } = yield* this.#inspect(errors);
              const earliest = Math.min(first?.due ?? Infinity, retryAt);
              const alarm = yield* this.#options.storage.getAlarm;
              // A successful pass consumed its maintenance writes. Acceptance
              // during recovery still needs another pass, even with no indexed wake.
              const changed = intent !== this.#intent;
              const now = Date.now();
              // A new acceptance may have aged past its one-millisecond wake
              // during recovery. Retain its own deadline, never the stale
              // native alarm that triggered this delivery.
              const accepted =
                changed && this.#intent !== undefined
                  ? Math.max(now + 1, this.#intent.due)
                  : Infinity;
              if (earliest === Infinity) {
                if (accepted !== Infinity) {
                  const due = Math.min(
                    accepted,
                    alarm !== null && alarm > now ? alarm : Infinity,
                  );
                  if (alarm !== due) yield* this.#options.storage.setAlarm(due);
                } else if (!changed && mode !== "failed" && alarm !== null)
                  yield* this.#options.storage.deleteAlarm;
                return;
              }
              const due = Math.min(
                accepted,
                (mode !== "drained" || changed) &&
                  alarm !== null &&
                  alarm > delivered
                  ? alarm
                  : Infinity,
                Math.max(Date.now() + 1, earliest),
              );
              if (alarm !== due) yield* this.#options.storage.setAlarm(due);
              if (
                first !== null &&
                first.due === earliest &&
                !this.#reported.has(first.owner)
              ) {
                this.#reported.add(first.owner);
                yield* this.#options.report({ owner: first.owner, due });
              }
            }),
          ),
        ),
        // Surface read errors only after committing the other owners' alarm.
        Effect.andThen(() =>
          errors.length === 0
            ? Effect.void
            : Effect.failCause(
                Cause.fromReasons(errors.flatMap((error) => error.reasons)),
              ),
        ),
      );
    });
  }

  /** Join a live pass; every owner gets a turn and repair runs on every exit. */
  fire(): Effect.Effect<void, WatchdogError> {
    return Effect.suspend(() => {
      if (this.#active !== undefined) {
        this.#joined = true;
        return Deferred.await(this.#active);
      }
      const done = Deferred.makeUnsafe<undefined, WatchdogError>();
      this.#active = done;
      return this.#drain().pipe(
        Effect.as(undefined),
        Effect.onExit((exit) => {
          this.#active = undefined;
          return Deferred.done(done, exit);
        }),
      );
    });
  }

  #arm(due: number): Effect.Effect<void, WatchdogError> {
    const storage = this.#options.storage;
    return storage.getAlarm.pipe(
      Effect.flatMap((alarm) => {
        const next = Math.max(Date.now() + 1, due);
        this.#intent = { due: next };
        return alarm === null || alarm > next
          ? storage.setAlarm(next)
          : Effect.void;
      }),
    );
  }

  #drain(): Effect.Effect<void, WatchdogError> {
    return Effect.uninterruptibleMask((restore) =>
      Effect.gen({ self: this }, function* () {
        const started = Date.now();
        const causes: Cause.Cause<WatchdogError>[] = [];
        const pass = yield* Effect.exit(
          restore(
            Effect.gen({ self: this }, function* () {
              for (const source of this.#options.sources) {
                const retry = this.#retries.get(source);
                if (retry !== undefined && retry.due > Date.now()) continue;
                const result = yield* Effect.exit(source.drain);
                if (Exit.isFailure(result)) {
                  // Typed failures allow later owners a turn. A defect or
                  // interruption ends the pass without discarding its reasons.
                  if (!result.cause.reasons.every(Cause.isFailReason))
                    return yield* Effect.failCause(result.cause);
                  this.#backoff(source, false);
                  causes.push(result.cause);
                } else if (retry !== undefined && !retry.unreadable) {
                  this.#retries.delete(source);
                }
              }
            }),
          ),
        );
        if (Exit.isFailure(pass)) causes.push(pass.cause);
        const repair = this.#repair(
          causes.length === 0 ? "drained" : "failed",
          started,
        );
        const repaired = yield* Effect.exit(repair);
        if (Exit.isFailure(repaired)) causes.push(repaired.cause);
        // A joiner may have released a lease after its source was read.
        // Re-read without draining twice, before either caller can return.
        while (this.#joined) {
          this.#joined = false;
          const refreshed = yield* Effect.exit(repair);
          if (Exit.isFailure(refreshed)) causes.push(refreshed.cause);
        }
        const reasons = causes.flatMap((cause) => cause.reasons);
        const failures = reasons
          .filter(Cause.isFailReason)
          .map((reason) => reason.error);
        let cause: Cause.Cause<WatchdogError> =
          Cause.fromReasons<WatchdogError>(
            reasons.filter((reason) => !Cause.isFailReason(reason)),
          );
        if (failures.length > 0)
          cause = Cause.combine(
            cause,
            Cause.fail(
              new WatchdogError(
                "wake_unavailable",
                new AggregateError(
                  failures,
                  "Durable wake owners could not finish",
                ),
              ),
            ),
          );
        if (cause.reasons.length > 0) return yield* Effect.failCause(cause);
      }),
    );
  }
}
