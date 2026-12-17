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

/** Canonical alarm arbitration; domain owners retain claims and due decisions. */
export class DurableWakesEffect {
  readonly #options: DurableWakesEffectOptions;
  readonly #reported = new Set<string>();
  #active: Deferred.Deferred<undefined, WatchdogError> | undefined;
  #intent = Symbol();

  constructor(options: DurableWakesEffectOptions) {
    this.#options = options;
  }

  /** Atomically commit local authority and its recovery intent. */
  commit<A, E>(body: Effect.Effect<A, E>): Effect.Effect<A, E | WatchdogError> {
    return this.#options.storage.transaction(
      Effect.suspend(() => this.#arm(Date.now() + 1)).pipe(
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
    return this.#repair("repair");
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
    return Effect.suspend(() => {
      const intent = this.#intent;
      const delivered = started ?? Date.now();
      return this.#options.recover.pipe(
        Effect.andThen(
          this.#options.storage.transaction(
            Effect.gen({ self: this }, function* () {
              let first: DurableWake | null = null;
              for (const source of this.#options.sources) {
                const wake = yield* source.next;
                if (wake !== null && (first === null || wake.due < first.due))
                  first = wake;
              }
              const alarm = yield* this.#options.storage.getAlarm;
              // A successful pass consumed its maintenance writes. Acceptance
              // during recovery still needs another pass, even with no indexed wake.
              const changed = intent !== this.#intent;
              if (first === null) {
                if (!changed && mode !== "failed" && alarm !== null)
                  yield* this.#options.storage.deleteAlarm;
                return;
              }
              const due = Math.min(
                (mode !== "drained" || changed) &&
                  alarm !== null &&
                  alarm > delivered
                  ? alarm
                  : Infinity,
                Math.max(Date.now() + 1, first.due),
              );
              if (alarm !== due) yield* this.#options.storage.setAlarm(due);
              if (!this.#reported.has(first.owner)) {
                this.#reported.add(first.owner);
                yield* this.#options.report({ owner: first.owner, due });
              }
            }),
          ),
        ),
      );
    });
  }

  /** Join a live pass; every owner gets a turn and repair runs on every exit. */
  fire(): Effect.Effect<void, WatchdogError> {
    return Effect.suspend(() => {
      if (this.#active !== undefined) return Deferred.await(this.#active);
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
        this.#intent = Symbol();
        const next = Math.max(Date.now() + 1, due);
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
                const result = yield* Effect.exit(source.drain);
                if (Exit.isFailure(result)) {
                  // Typed failures allow later owners a turn. A defect or
                  // interruption ends the pass without discarding its reasons.
                  if (result.cause.reasons.every(Cause.isFailReason))
                    causes.push(result.cause);
                  else return yield* Effect.failCause(result.cause);
                }
              }
            }),
          ),
        );
        if (Exit.isFailure(pass)) causes.push(pass.cause);
        const repaired = yield* Effect.exit(
          this.#repair(causes.length === 0 ? "drained" : "failed", started),
        );
        if (Exit.isFailure(repaired)) causes.push(repaired.cause);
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
