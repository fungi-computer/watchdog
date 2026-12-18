/** One durable owner's contribution to a shared Cloudflare alarm. */
export type DurableWake = {
  readonly owner: string;
  readonly due: number;
};

/** Native storage operations; transactions must include SQL and alarm writes. */
export type DurableWakeStorage = {
  /** Read the native alarm, including writes in the current transaction. */
  getAlarm(): Promise<number | null>;
  /** Set the native alarm to an absolute Unix time in milliseconds. */
  setAlarm(due: number): Promise<void>;
  /** Remove the native alarm. */
  deleteAlarm(): Promise<void>;
  /** Atomically commit or roll back the callback's SQL and alarm writes. */
  transaction<A>(body: () => Promise<A>): Promise<A>;
};

/** The domain owner retains its due decisions, claims, retries and idempotency. */
export type DurableWakeSource = {
  /** Inspect owner-local durable obligations without upstream I/O; null when settled. */
  next(): DurableWake | null | Promise<DurableWake | null>;
  /** Run a bounded turn, retaining this owner's claims and retry policy. */
  drain(): Promise<void>;
};

/** Configuration for one activation; source order is also drain order. */
export type DurableWakesOptions = {
  readonly storage: DurableWakeStorage;
  readonly sources: readonly DurableWakeSource[];
  /** Reconcile local durable state before inspecting the owners. No upstream I/O. */
  readonly recover?: () => Promise<void>;
  /** Called once per selected owner in this activation. */
  readonly report?: (wake: DurableWake) => void;
};
