# web

The management console: a **React 19 + TypeScript SPA** (Vite, Tailwind v4, shadcn-style
`radix-ui` components, self-hosted Geist fonts). Built into `web/dist`, which the `cairn-web` crate
embeds into the binary and the server serves at the root of the web-console listener
(`CAIRN_CONSOLE_ADDR`, :7374). **Excluded from the cargo workspace** — its gate is `npm run lint`
(ESLint 10 with `jsx-a11y-x`) + `npm run build` (strict `tsc` + vite), followed by
`npm audit --omit=dev --audit-level=moderate` and `npm audit --audit-level=high`; it is not covered
by cargo (see the root `../AGENTS.md`).

For a live browser pass against a disposable running node, set `CAIRN_E2E_CONSOLE_URL`,
`CAIRN_E2E_ACCESS_KEY`, and `CAIRN_E2E_SECRET_KEY`, then run `npm run e2e`. The Chrome/axe harness
creates isolated bucket/user fixtures, covers every route at desktop and mobile widths, and removes
those fixtures before exit.

`npm run test:performance` runs bounded Chrome regressions against a temporary Vite server with
mocked management calls: resource lifecycle/refresh races, replication status and editor safety,
and 2,000-bucket pagination at desktop and mobile widths. Each viewport suite has a 60-second deadline. It needs Chrome (`CHROME_BIN` overrides the executable), creates no Cairn
data, and removes its browser profile on exit, including startup failures. Six startup fixtures
run first; initialization has a fixed 30-second deadline and bounded stderr diagnostics. Browser shutdown
waits two seconds after SIGTERM before falling back to SIGKILL with a second two-second deadline.

## Layout (`src/`)
- `main.tsx` / `app.tsx` / `routes.tsx` — entry, provider shell (`ThemeProvider` → `AuthProvider` →
  router), routing. Add a page here.
- `views/` — one file per route (`buckets`, `bucket-detail` + nested `bucket-browser`/`-settings`,
  `users`, `overview`, `metrics`, `replication`, `tags`, `activity`, `credentials`, `login`).
- `components/` — hand-written shared web console (`permission-builder.tsx`, `data-table.tsx`,
  `share-dialog.tsx`, `object-preview.tsx` (the in-place object viewer), the `*-card.tsx` settings
  panels, `app-shell.tsx`/`app-sidebar.tsx`).
  `components/primitives/` — the generated shadcn/radix primitives; treat as vendored, regenerate via the
  shadcn CLI rather than hand-editing.
- `lib/` — `api.ts` (the `/api/v1` client + the error humanizer), `s3.ts` (object data plane,
  including `previewUrl`/`getObjectText` for the viewer), `preview.ts` (type detection + size caps),
  `markdown.tsx` (a safe, element-only Markdown subset),
  `live.ts` (SSE), `use-resource.ts` (data-fetch hook), `policy.ts` (policy↔builder codec),
  `types.ts`, `format.ts`, `activity.ts`, `utils.ts` (`cn`). `hooks/`, `providers/`.

## Invariants & rules
- **The web console is a pure presentation layer** over the control plane (ARCH 23) — it holds no privileged
  logic. Every server call goes through the `api` object in `lib/api.ts` (or `lib/s3.ts` for object
  bytes); **never** hand-roll a `fetch` to `/api/v1` in a view.
- **Unrecognized policy keys are preserved, never normalized away.** `policyToPreset` only recognizes
  the strict preset `{Version, Statement:[{Effect, Action, Resource}]}` shape; a seeded policy with
  `Condition`, `Sid`, or any extra document/statement key stays custom and the mount emission returns
  the parsed seed verbatim (no silent widening on Save).
- **Route-scoped views reset on target change.** `BucketBrowser`, `MultipartUploads`, and `UserDetail`
  wrap a route-parameter-keyed page component so dialogs, selections, upload progress, and stale
  listing refreshes cannot leak across buckets/users; pending confirmations also capture their target
  bucket/id and in-flight upload completions are ignored after unmount.
- **Persistent-share links are one-time output.** `share-dialog.tsx` may show/copy the URL returned
  by mint, but list/manage views receive only a stable non-secret share id and must never
  reconstruct `/share/{token}` or offer an existing-link copy action.
- **Auth is the server's httpOnly session cookie**, set by `POST /session` for local access-key
  sign-in or by the console-listener OIDC callback as an opaque prefixed token whose hash lives in
  `oidc_sessions`. Management calls use `credentials: "same-origin"` and send **no** `Authorization`
  header; the cookie is never readable from JS — **never** put a token in `localStorage`/
  `sessionStorage`. The server honours that cookie only on the control listener. Login offers the
  OIDC link only when `/session/oidc/status` says enabled (status failure hides SSO, never blocks
  local sign-in), and maps fixed `oidc_error` hash-query codes to static copy without rendering raw
  query or provider text. System → Authentication (`views/authentication.tsx`) is the write-only
  OIDC settings page: never prefill/render the client secret, show environment-managed fields
  disabled, send the loaded `revision`, confirm disabling, and keep all calls through `lib/api.ts`. `lib/s3.ts` asks the management API for an exact
  data-origin SigV4 URL backed by a durable, bucket-scoped temporary session, then sends the raw S3
  request with `credentials: "omit"`. JavaScript retains only the public session handle in memory;
  the signing secret never leaves the server. (The "Bearer" copy in
  `users`/`user-detail`/`login` views is about end-user credentials, not console authentication.)
- **Browser dot segments fail closed.** WHATWG URL parsing removes literal and percent-encoded `.`
  / `..` path segments. `lib/s3.ts` and the server presign boundary reject these keys with an
  SDK/CLI fallback message; never normalize, retarget, or proxy them through the control origin.
- **Object bytes are never rendered as active content in the console origin.** `object-preview.tsx`
  renders only through inert paths (media elements; a PDF frame whose URL forces
  `response-content-type=application/pdf`, which `nosniff` then pins; text and bounded Office XML
  rendered as text — never `innerHTML`, never a same-origin navigation to the object). A stored `text/html` or
  `image/svg+xml` object would otherwise be stored XSS. Do not add a `sandbox` to the PDF frame: it
  breaks the built-in viewer, which is script-driven. The API response opts into compatible COEP
  only for authorized inline PDF previews and permits framing only by the signed console origin.
- **Hash routing on purpose** (`createHashRouter`). The server serves the SPA shell only at `/` and
  concrete embedded assets; management and forced-download shares have explicit server routes, and all other console paths fail closed. Don't switch to
  a browser router without defining an explicit, non-S3 server route family.
- **Recursive delete must converge.** A protected Object Lock version can make the control API
  return `more=true` indefinitely. Stop automatic retries after any zero-deletion pass, and
  de-duplicate failures by the exact `(key, version_id)` identity across partial passes.
- **`vite.config.ts` sets `base: "./"`** so assets are referenced relatively (`./assets/index-*`).
  `cairn-web`'s `index_referenced_bundles_are_embedded` test depends on this shape — **don't change
  it**. A real build is required: without `dist/` the crate embeds a placeholder that fails that test.
- `@/` aliases `src/` (vite + tsconfig). `tsc -b` runs in strict mode with `noUnusedLocals`/
  `noUnusedParameters` — dead imports/vars fail the build, not just lint.

## Notes
- Fetch data with `useResource(load, deps)`: it keeps stale data on screen during a refresh
  (`refreshing` vs first-load `loading`) and coalesces refresh bursts into one pending reload per dependency generation. Cleanup discards
  stale responses and queued work on navigation or unmount. Surface errors via
  `errorMessage(e, fallback)` from `lib/api.ts` — the humanizer maps S3/control `<Code>`s to
  operator-readable copy; don't render raw server strings.
- Live updates: subscribe a view with `useLiveTopic` (`lib/live.ts`), one multiplexed `EventSource`
  per tab. EventSource can't send headers, so it mints a single-use ticket (`POST /events/ticket`)
  and opens with `?ticket=`. It degrades silently to the per-view Refresh button.
- Every view is route-lazy in `routes.tsx`; the Metrics view adds a nested `Suspense` boundary in
  `metrics-route.tsx` to keep `recharts` in its own chunk. Keep page and heavy-dependency code off
  the initial shell path the same way, and retain the route error boundary for failed deployment
  chunk loads.
- Theme: light/dark/`system` via a `.dark` class on `<html>` + `color-scheme` (`theme-provider.tsx`);
  design tokens are oklch CSS vars in `globals.css`.
- Visual system: `../docs/design.md` (Vercel/Geist minimalism, 1px borders not shadows, neutral
  primary, semantic colour only when it means something, AAA-where-it-helps, honour
  `prefers-reduced-motion`); product intent in `../docs/product.md`.
- Rust embed side: `../crates/cairn-web/`. Spec: `../docs/control-plane.md` (22–24).

Endpoint diagnostics are session-scoped in `endpoints-provider.tsx`, backed by `/system/endpoints`. Share Download uses console delivery; inline preview and S3 links require the API origin. Never add a console inline rendering path or a relative-link fallback.
