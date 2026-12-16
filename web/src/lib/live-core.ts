// Connection mechanics for the console's live-update SSE channel. Kept free of React and
// application imports so the race-sensitive stream lifecycle can be unit-tested directly; the
// React hook and API client wiring live in `live.ts`.

export type LiveListener = (data: unknown) => void;

/** The subset of `EventSource` the live layer uses (also satisfied by test doubles). */
export interface LiveEventSource {
  onopen: ((event: Event) => void) | null;
  onerror: ((event: Event) => void) | null;
  addEventListener(type: string, listener: (event: { data: string }) => void): void;
  close(): void;
}

export interface LiveCoreOptions {
  /** Mint a fresh single-use stream ticket from the API. */
  eventsTicket: () => Promise<{ ticket: string }>;
  /** Construct a source for the fully-built stream URL. */
  createSource: (url: string) => LiveEventSource;
  setTimeout?: (fn: () => void, ms: number) => unknown;
  clearTimeout?: (handle: unknown) => void;
  random?: () => number;
}

/**
 * Owns the single multiplexed SSE connection, its ticket acquisition, reconnect backoff, and
 * pause/resume state. Every asynchronous open carries a monotonic generation token re-checked
 * after the ticket await so a superseded/hidden/stopped attempt can never install a source,
 * schedule a reconnect, or leak a stream.
 */
export class LiveCore {
  readonly listeners = new Map<string, Set<LiveListener>>();
  private source: LiveEventSource | null = null;
  private openTopics = "";
  private reopenTimer: unknown = null;
  private coalesceTimer: unknown = null;
  private failures = 0;
  private paused = false;
  /** Bumped by every cancellation/supersession; async opens must match it to proceed. */
  private generation = 0;
  private readonly options: LiveCoreOptions;
  private readonly setTimeoutFn: (fn: () => void, ms: number) => unknown;
  private readonly clearTimeoutFn: (handle: unknown) => void;
  private readonly random: () => number;

  constructor(options: LiveCoreOptions) {
    this.options = options;
    this.setTimeoutFn =
      options.setTimeout ?? ((fn, ms) => setTimeout(fn, ms));
    this.clearTimeoutFn =
      options.clearTimeout ?? ((handle) => clearTimeout(handle as ReturnType<typeof setTimeout>));
    this.random = options.random ?? Math.random;
  }

  /** Backoff for the Nth consecutive failure: 1s, 2s, 4s, … capped at 30s, with ±20% jitter. */
  private backoffMs(n: number): number {
    const base = Math.min(30_000, 1000 * 2 ** Math.min(n, 5));
    return Math.round(base * (0.8 + this.random() * 0.4));
  }

  /** The topics with at least one live subscriber, as a stable comma-joined key. */
  private activeTopics(): string {
    return [...this.listeners.keys()]
      .filter((t) => (this.listeners.get(t)?.size ?? 0) > 0)
      .sort()
      .join(",");
  }

  private closeStream() {
    // Any pending open belongs to an older generation and must not install a source later.
    this.generation += 1;
    if (this.source) {
      this.source.close();
      this.source = null;
    }
    this.openTopics = "";
  }

  private scheduleReopen(delayMs: number) {
    if (this.reopenTimer != null) return;
    this.reopenTimer = this.setTimeoutFn(() => {
      this.reopenTimer = null;
      void this.openStream();
    }, delayMs);
  }

  async openStream(): Promise<void> {
    if (this.paused) return; // hidden tab: don't hold a stream open
    const topics = this.activeTopics();
    if (topics === "") {
      this.closeStream();
      return;
    }
    // Already streaming exactly these topics — nothing to do.
    if (this.source && topics === this.openTopics) return;
    this.closeStream();
    const token = this.generation;

    let ticket: string;
    try {
      ticket = (await this.options.eventsTicket()).ticket;
    } catch {
      // Ignore a late failure from an attempt that was superseded, paused, or stopped; only the
      // still-current attempt may advance the backoff or schedule a reconnect.
      if (this.generation !== token || this.paused) return;
      // Not authed yet, or the server has no SSE — retry with backoff; views keep working via
      // their Refresh button in the meantime.
      this.failures += 1;
      this.scheduleReopen(this.backoffMs(this.failures));
      return;
    }
    // The ticket was awaited: re-check that this attempt is still current and the tab is active.
    // A newer open replaced it, `stopLive` ran, or the tab went hidden while the ticket was in
    // flight — discard the ticket without creating or leaking a stream.
    if (this.generation !== token || this.paused) return;
    const want = this.activeTopics();
    if (want === "") return;

    const url = `/api/v1/events/stream?ticket=${encodeURIComponent(ticket)}&topics=${encodeURIComponent(want)}`;
    const src = this.options.createSource(url);
    this.source = src;
    this.openTopics = want;
    // A clean open clears the failure count so a normal reconnect doesn't inherit a long backoff.
    src.onopen = () => {
      if (this.source === src) this.failures = 0;
    };
    for (const topic of want.split(",")) {
      src.addEventListener(topic, (e) => {
        if (this.source !== src) return;
        let data: unknown;
        try {
          data = JSON.parse(e.data);
        } catch {
          data = undefined;
        }
        this.listeners.get(topic)?.forEach((fn) => fn(data));
      });
    }
    // EventSource auto-reconnect would reuse the now-consumed single-use ticket, so drive
    // reconnection ourselves: close and reopen with a fresh ticket after an exponential, jittered
    // backoff (so a persistently failing endpoint is not hammered every few seconds).
    src.onerror = () => {
      if (this.source === src) {
        this.closeStream();
        this.failures += 1;
        this.scheduleReopen(this.backoffMs(this.failures));
      }
    };
  }

  /**
   * Tear the live layer down completely — called on logout. Closes the stream, cancels pending
   * reconnects, ignores any in-flight ticket await, and forgets the backoff state.
   */
  stop() {
    this.closeStream();
    if (this.reopenTimer != null) {
      this.clearTimeoutFn(this.reopenTimer);
      this.reopenTimer = null;
    }
    if (this.coalesceTimer != null) {
      this.clearTimeoutFn(this.coalesceTimer);
      this.coalesceTimer = null;
    }
    this.failures = 0;
  }

  /** Pause the stream while the tab is hidden and resume + reconcile when visible again. */
  setPaused(paused: boolean) {
    this.paused = paused;
    if (paused) {
      this.closeStream();
    } else {
      this.reconcileSoon();
    }
  }

  /** Coalesce a burst of subscribe/unsubscribe (e.g. a route change) into one reopen. */
  reconcileSoon() {
    if (this.coalesceTimer != null) return;
    this.coalesceTimer = this.setTimeoutFn(() => {
      this.coalesceTimer = null;
      if (this.activeTopics() !== this.openTopics) void this.openStream();
    }, 50);
  }

  subscribe(topic: string, fn: LiveListener): () => void {
    let set = this.listeners.get(topic);
    if (!set) {
      set = new Set();
      this.listeners.set(topic, set);
    }
    set.add(fn);
    this.reconcileSoon();
    return () => {
      this.listeners.get(topic)?.delete(fn);
      this.reconcileSoon();
    };
  }
}
