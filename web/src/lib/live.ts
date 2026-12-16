// App-level live-update layer over the server's Server-Sent-Events channel (one multiplexed
// EventSource per tab). Views subscribe to a topic with `useLiveTopic`; the manager keeps a single
// connection open carrying the union of subscribed topics, mints a fresh single-use ticket for each
// (re)connection, and dispatches each `event: <topic>` frame to that topic's subscribers. On error
// or the server's periodic stream close it reconnects with backoff. Falls back silently to each
// view's existing Refresh button when the stream can't be established.

import { useEffect, useRef } from "react";
import { api } from "@/lib/api";
import { LiveCore } from "@/lib/live-core";

const live = new LiveCore({
  eventsTicket: () => api.eventsTicket(),
  createSource: (url) => new EventSource(url),
});

// Pause the stream while the tab is hidden (no user is watching, so don't drive the refresh
// cadence), and resume on return. Registered once at module load.
if (typeof document !== "undefined") {
  document.addEventListener("visibilitychange", () => {
    live.setPaused(document.hidden);
  });
}

/**
 * Tear the live layer down completely — called on logout. Closes the stream, cancels pending
 * reconnects, and forgets the backoff state so a later login starts clean. Subscriptions are left
 * intact (mounted views re-open the stream); a logout unmounts them anyway.
 */
export function stopLive() {
  live.stop();
}

/**
 * Subscribe a view to a live topic. The server emits an empty *pulse* per topic on its cadence;
 * `onMessage` fires for each pulse, and views pass a `refresh` so live data flows through their
 * existing (authenticated) fetch path. The subscription is torn down on unmount.
 *
 * `minIntervalMs` throttles how often `onMessage` actually fires (leading + trailing), independent
 * of the pulse cadence — use it for views whose refresh is expensive (e.g. a per-bucket fan-out) so
 * a 3 s pulse cadence does not trigger a request storm. A trailing call guarantees the view still
 * converges to the latest state after a burst.
 */
export function useLiveTopic(
  topic: string,
  onMessage: (data: unknown) => void,
  minIntervalMs = 0,
) {
  const cb = useRef(onMessage);
  cb.current = onMessage;
  useEffect(() => {
    let last = 0;
    let trailing: ReturnType<typeof setTimeout> | null = null;
    const fire = (data: unknown) => {
      if (minIntervalMs <= 0) {
        cb.current(data);
        return;
      }
      const now = Date.now();
      const wait = last + minIntervalMs - now;
      if (wait <= 0) {
        last = now;
        cb.current(data);
      } else if (trailing == null) {
        trailing = setTimeout(() => {
          trailing = null;
          last = Date.now();
          cb.current(data);
        }, wait);
      }
    };
    const unsub = live.subscribe(topic, fire);
    return () => {
      unsub();
      if (trailing != null) clearTimeout(trailing);
    };
  }, [topic, minIntervalMs]);
}
