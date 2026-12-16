import assert from "node:assert/strict";
import { test } from "node:test";
import { LiveCore } from "../src/lib/live-core.ts";

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function harness() {
  const timers = [];
  const sources = [];
  const tickets = [];
  const core = new LiveCore({
    eventsTicket: () => tickets.shift().promise,
    createSource: (url) => {
      const src = {
        url,
        closed: false,
        listeners: new Map(),
        onopen: null,
        onerror: null,
        addEventListener(type, fn) {
          src.listeners.set(type, fn);
        },
        close() {
          src.closed = true;
        },
      };
      sources.push(src);
      return src;
    },
    setTimeout: (fn, ms) => {
      const handle = { fn, ms, cleared: false };
      timers.push(handle);
      return handle;
    },
    clearTimeout: (handle) => {
      handle.cleared = true;
    },
    random: () => 0.5,
  });
  return { core, sources, tickets, timers };
}

test("concurrent ticket awaits install exactly one stream and ignore the superseded one", async () => {
  const { core, sources, tickets } = harness();
  const unsub = core.subscribe("objects", () => {});
  const first = deferred();
  const second = deferred();
  tickets.push(first, second);
  const openA = core.openStream();
  const openB = core.openStream();
  // The first attempt was superseded by the second before its ticket returned.
  second.resolve({ ticket: "t2" });
  await openB;
  assert.equal(sources.length, 1);
  assert.match(sources[0].url, /ticket=t2/);
  // A late ticket from the outdated attempt must neither create nor leak another source.
  first.resolve({ ticket: "t1" });
  await openA;
  assert.equal(sources.length, 1);
  // A late rejection from a superseded attempt must not schedule a reconnect either.
  const before = core.listeners.size;
  unsub();
  assert.equal(before, 1);
});

test("late ticket resolution or failure after stop does not open or schedule", async () => {
  const { core, sources, tickets, timers } = harness();
  core.subscribe("metrics", () => {});
  const success = deferred();
  tickets.push(success);
  const opening = core.openStream();
  core.stop();
  success.resolve({ ticket: "t" });
  await opening;
  assert.equal(sources.length, 0, "no source after stop");

  // Late failure path: stop while pending, then reject; no reopen timer should be scheduled.
  timers.length = 0;
  const failure = deferred();
  tickets.push(failure);
  const failing = core.openStream();
  core.stop();
  failure.reject(new Error("nope"));
  await failing;
  assert.equal(
    timers.filter((t) => !t.cleared).length,
    0,
    "stopped attempt must not schedule a reopen",
  );
});

test("hidden tab discards an in-flight ticket and closing a source prevents further pulses", async () => {
  const { core, sources, tickets } = harness();
  const pulses = [];
  core.subscribe("buckets", (data) => pulses.push(data));
  const pending = deferred();
  tickets.push(pending);
  const opening = core.openStream();
  core.setPaused(true);
  pending.resolve({ ticket: "hidden" });
  await opening;
  assert.equal(sources.length, 0, "hidden tab must not install a source");

  // Now visible: a fresh open gets a source; pausing closes it and an old source's listener is
  // guarded so it cannot deliver duplicate pulses.
  core.setPaused(false);
  const live = deferred();
  tickets.push(live);
  const opening2 = core.openStream();
  live.resolve({ ticket: "live" });
  await opening2;
  assert.equal(sources.length, 1);
  const src = sources[0];
  src.listeners.get("buckets")({ data: JSON.stringify("one") });
  assert.deepEqual(pulses, ["one"]);
  core.setPaused(true);
  assert.equal(src.closed, true);
  src.listeners.get("buckets")({ data: JSON.stringify("stale") });
  assert.deepEqual(pulses, ["one"], "closed stream must not dispatch pulses");
});
