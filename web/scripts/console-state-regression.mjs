// Source-level guard for the console navigation invariants that cannot be exercised without a
// live router: route-parameter views are keyed by the parameter (resetting dialogs/state), and
// in-flight upload completions ignore updates after unmount. The pure policy tests cover the
// custom-policy preservation path separately.

import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { test } from "node:test";

const read = (path) => readFile(new URL(`../src/${path}`, import.meta.url), "utf8");

test("bucket and user views remount on route-parameter changes", async () => {
  const browser = await read("views/bucket-browser.tsx");
  assert.match(browser, /<BucketBrowserPage key=\{name\} name=\{name\}/);
  assert.match(browser, /setPendingDelete\(\{ bucket: name, key: o\.key \}\)/);
  assert.match(browser, /setPendingFolderDelete\(\{ bucket: name, prefix: f \}\)/);
  assert.match(browser, /setPendingVersionDelete\(\{ bucket: name, version: v \}\)/);

  const uploads = await read("views/multipart-uploads.tsx");
  assert.match(uploads, /<MultipartUploadsPage key=\{name\} name=\{name\}/);
  assert.match(uploads, /setPending\(\{ bucket: name, upload: u \}\)/);

  const user = await read("views/user-detail.tsx");
  assert.match(user, /<UserDetailPage key=\{id\} id=\{id\}/);
  assert.match(user, /setConfirming\(\{ kind: "deactivate", userId: id \}\)/);
});

test("stale in-flight uploads do not refresh or publish into another bucket view", async () => {
  const browser = await read("views/bucket-browser.tsx");
  assert.match(browser, /const mountedRef = useRef\(true\)/);
  assert.match(browser, /if \(!mountedRef\.current\) return;/);
  assert.match(browser, /seqRef\.current \+= 1/);
});
