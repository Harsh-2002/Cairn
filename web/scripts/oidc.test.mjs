import assert from "node:assert/strict";
import { test } from "node:test";
import {
  boundedText,
  classifyOidcFailure,
  oidcDisplayName,
  oidcLoginError,
  parseList,
  validateOidcDraft,
} from "../src/lib/oidc.ts";

const valid = {
  enabled: true,
  displayName: "Pocket ID",
  issuer: "https://id.example.test",
  clientId: "cairn",
  clientSecret: "",
  scopes: "openid profile email groups",
  groupClaim: "groups",
  allowedGroups: "admins\ninfra",
};

test("login errors map to fixed copy and never echo unknown input", () => {
  assert.equal(oidcLoginError(null), null);
  assert.equal(oidcLoginError(""), null);
  assert.match(oidcLoginError("group_denied"), /group/);
  const unknown = oidcLoginError("<img src=x onerror=alert(1)>");
  assert.equal(unknown, oidcLoginError("failed"));
  assert.ok(!unknown.includes("<"));
  // Prototype keys must not resolve to inherited properties.
  assert.equal(oidcLoginError("constructor"), oidcLoginError("failed"));
  assert.equal(oidcLoginError("__proto__"), oidcLoginError("failed"));
});

test("display name falls back when blank", () => {
  assert.equal(oidcDisplayName("  Pocket ID "), "Pocket ID");
  assert.equal(oidcDisplayName(""), "Single sign-on");
  assert.equal(oidcDisplayName(undefined), "Single sign-on");
});

test("parseList splits on whitespace and commas and de-duplicates", () => {
  assert.deepEqual(parseList("openid, profile  email\ngroups openid"), [
    "openid",
    "profile",
    "email",
    "groups",
  ]);
  assert.deepEqual(parseList("  \n "), []);
});

test("draft validation mirrors the enabled-only requirements", () => {
  assert.equal(validateOidcDraft(valid, true), null);
  assert.equal(validateOidcDraft({ ...valid, enabled: false, issuer: "", allowedGroups: "" }, false), null);
  assert.match(validateOidcDraft(valid, false), /client secret/);
  assert.equal(validateOidcDraft({ ...valid, clientSecret: "s" }, false), null);
  assert.match(validateOidcDraft({ ...valid, issuer: "ftp://x" }, true), /issuer/i);
  assert.match(validateOidcDraft({ ...valid, scopes: "profile groups" }, true), /openid/);
  assert.match(validateOidcDraft({ ...valid, scopes: "openid" }, true), /groups/);
  assert.match(validateOidcDraft({ ...valid, allowedGroups: " " }, true), /allowed group/);
  assert.match(validateOidcDraft({ ...valid, scopes: Array.from({ length: 17 }, (_, i) => `s${i}`).join(" ") }, true), /16/);
});

test("409 failures separate environment management from revision conflicts", () => {
  assert.equal(classifyOidcFailure(409, "managed by CAIRN_OIDC_* variables"), "managed");
  assert.equal(classifyOidcFailure(409, "revision conflict"), "conflict");
  assert.equal(classifyOidcFailure(400, "bad"), "other");
  assert.equal(classifyOidcFailure(undefined, ""), "other");
});

test("bounded text collapses whitespace and truncates", () => {
  assert.equal(boundedText("a\n b"), "a b");
  assert.equal(boundedText(5), "");
  assert.equal(boundedText("x".repeat(400), 10), "xxxxxxxxxx…");
});

test("sign-in surfaces keep their structural guarantees", async () => {
  const { readFile } = await import("node:fs/promises");
  const read = (path) => readFile(new URL(`../src/${path}`, import.meta.url), "utf8");

  const routes = await read("routes.tsx");
  assert.match(routes, /path: "system\/authentication"/);
  assert.match(routes, /await import\("@\/views\/authentication"\)/);
  assert.doesNotMatch(await read("main.tsx") + (await read("app.tsx")), /views\/authentication/);

  const login = await read("views/login.tsx");
  // SSO is a full-page navigation to the server, never an XHR, and the raw error value is not rendered.
  assert.match(login, /href="\/api\/v1\/session\/oidc\/login"/);
  assert.doesNotMatch(login, /fetch\(/);
  assert.doesNotMatch(login, /\{searchParams\.get/);

  const form = await read("views/authentication.tsx");
  // The secret is never prefilled from, or rendered out of, the loaded settings.
  assert.match(form, /clientSecret: ""/);
  assert.doesNotMatch(form, /settings\.client_secret/);
});
