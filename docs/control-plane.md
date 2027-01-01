# Control plane: management API, web console, CLI

> Part of the Cairn reference docs. The section numbers below are stable identifiers used throughout the code and docs; see the index in [`AGENTS.md`](./AGENTS.md) and [`../AGENTS.md`](../AGENTS.md).

## 22. Management API

### 22.1 Role and shape

The management API is the control surface for operating Cairn, distinct from the S3 data surface. It is JSON over HTTP, versioned in its path, gated to administrators, and it is the single API that both the embedded web console and the command-line interface consume, so that whatever can be done in a browser can be done from a terminal and the two never drift. It is not on the object hot path, so it favours clear, stable, well-documented request and response shapes over raw throughput, and it returns errors in a JSON envelope rather than the S3 XML error document. It is served by the same handlers on both the API and console listeners. The API listener accepts explicit administrator credentials; the console additionally accepts its origin-bound session cookie. `/session` and `/events/*` exist only on the console. The console serves explicit binary-attachment `/share/{token}` downloads but never general S3 paths. `CAIRN_CONSOLE_ADDR=off` removes the console socket while native administration and S3 remain available.

### 22.2 Endpoints

Replication status reports exact `pending` (waiting, including scheduled retries), `claimed`
(leased by a worker), and `failed` counts per bucket and per destination in `by_target`. The
store-wide summary uses the same distinction. `lag_seconds` retains its waiting-queue meaning;
it is not transfer progress or a destination integrity check. Failed-entry listings carry the
stable outbox `id` and nullable `target_arn` so failures to different destinations remain distinct.
Their legacy `next_attempt_at_ms` is the last scheduled attempt time, not a promise of another
automatic attempt: terminal failures require an operator retry.


The API exposes an overview of the store, returning the bucket and object counts, the logical and physical storage totals and thus the achieved compression ratio, and summary replication health. It exposes listing and creating buckets, and a per-bucket detail that returns the bucket's size in logical and physical bytes, its object and version counts, its versioning and ownership state, and each of its configuration aspects, namely its policy, ACL, CORS, lifecycle, replication, tag set, public-access-block, encryption, and object-TTL settings, with operations to read and update each aspect so the web console can present and edit them; the same configuration is settable through the S3 subresource operations, and the management API is a convenience over the same stored state. The object-TTL endpoint is `GET`/`PUT /buckets/{name}/object-ttl`; it is off by default, accepts `{"enabled":true,"max_ttl_secs":31536000}`, and never assigns a TTL to an existing object. It exposes a force-delete of a bucket that empties it by paging through its contents rather than loading it, for the common operator need to remove a populated bucket, and the same bounded-paging mechanism backs a recursive prefix (folder) delete that permanently removes every object and version beneath a key prefix in one operation, reporting the count removed and signalling with a continuation flag when a very large folder needs the call repeated. These administrator operations are not an Object Lock bypass: the metadata writer evaluates the current retention/legal-hold state atomically with each deletion. A force-delete that encounters protected versions leaves their rows and blobs in place and returns `409`; if unlocked versions were removed before that result, a `DeleteBucketContents` activity entry records the partial destructive write. Recursive deletion continues forward to later unlocked versions and returns a bounded failure list whose entries each carry the exact protected key and version id, with `more=true` while protected or unreported rows remain. Clients de-duplicate failures by that stable pair and stop automatic retry when a pass deletes zero rows. Object-Lock bucket creation likewise commits the bucket, Enabled versioning, and immutable enabled configuration in one writer mutation. It exposes a paged object listing for the data browser, and the minting of Cairn signed public-read (share) URLs for sharing or testing. Console routes whose answer is derived from object-index state — the object listing, the recursive prefix delete, the bucket delete, the overview and per-bucket detail totals, and the tag listings — fold the acknowledged-write overlay before they read, so a just-acknowledged PUT is visible and a force-empty cannot page past a row that has not reached the index yet. It exposes user management, namely creating, listing, updating, and deactivating users and rotating their credentials, and the minting of **STS-style temporary session credentials** (`POST /credentials/temporary`) bounded to a 15-minute-to-12-hour lifetime. Its required inline policy is a requested permissions boundary, not a replacement for the administrator's restrictions: the stored session policy uses that boundary's Allows and retains every explicit Deny from the parent identity policy. The endpoint returns the temporary access key, secret, and opaque session token exactly once (Section 14.6). It exposes the activity and audit log with a bounded result limit, and a stored time-series of API request metrics for the usage-analytics view, queryable over a selectable range and downsampled server-side so a chart stays light regardless of traffic (Section 26.5). It exposes replication operations: listing failed replication entries and retrying them, viewing per-bucket replication status, resyncing (backfilling existing objects into replication) through `POST /buckets/{name}/replication/resync` (with `force`/`only_encrypted` query params), and managing the replication targets through the replication-target endpoints. It exposes a bucket's **event-notification (webhook) configuration** — getting, replacing, and clearing the list of webhook endpoints (each an id, URL, event selectors, optional prefix/suffix filter, and optional HMAC secret) — at `GET`/`PUT`/`DELETE /buckets/{name}/notifications`; the get response reduces each endpoint's secret to a presence flag and never echoes the value, and the put validates every endpoint (non-empty unique id, `http(s)` URL, at least one event selector) before sealing a submitted HMAC key under the active master key and storing only its authenticated envelope. Omitting a write-only key preserves the existing value for that endpoint id; an empty string explicitly clears it. This is the only way to configure notifications, since the S3 `?notification` subresource targets SNS/SQS ARNs Cairn does not implement (Section 20.6). And it exposes the non-secret portions of the running configuration and the health and readiness state. Bucket configuration read-modify-write updates (replication targets and notifications) compare-and-swap the exact raw document they read and retry when a concurrent key rewrap or sibling administrator edit changes it, so neither update is lost. User PATCH and credential rotation are column-scoped compare-and-swap transitions on the observed user state (`updated_at`, and the stored secret hash for rotation), so a stale update cannot resurrect a deactivated user or return a losing credential. Import job claims carry a per-run token and every claim/cancel/resume/complete/reclaim/fail transition is conditional on the observed state and token; resuming a Running job is refused. Every mutating endpoint records an audit entry.

Administrative deletion commits exact cleanup debt with each authoritative removal (Section 8).
Reported deletion counts describe removed metadata; physical unlink is deferred to the shared
claimed cleanup path and outstanding debt survives bucket deletion.

Import-job history at `GET /imports` is a bounded management listing: `limit` is strictly
`1..1000` (default 1000), `cursor` is the opaque `next_cursor` from the preceding response, and a
null `next_cursor` marks the final page. Ordering is stable newest-first across equal timestamps.
The source secret is excluded at the metadata projection, not merely hidden during JSON encoding.

Persistent shares use a secret-once contract. `POST /buckets/{name}/objects/shares` returns the
stable non-secret `id`, raw bearer `token`, absolute data-origin `url`, and expiry exactly once.
`GET /buckets/{name}/objects/shares[?key=...]` and
`GET /buckets/{name}/objects/shares/{id}` return only the id and non-secret share metadata; they
never return the token, its lookup hash, or a URL from which the bearer could be reconstructed.
`DELETE /buckets/{name}/objects/shares/{id}` revokes by stable id. The CLI and console follow the
same contract: existing-share lists can inspect/revoke but cannot recover or copy an old link.

Share creation accepts `delivery: "api" | "console_download"` (default `api`). API delivery accepts inline or attachment disposition. Console delivery requires an enabled/resolvable console, defaults to attachment and rejects explicitly inline disposition. Both endpoints redeem the same capability; the console always forces an attachment. The console UI defaults to Download; View in browser uses API delivery. CLI `share create --delivery console-download` selects console links; CLI default `api` works headlessly. Saved metadata and revocation use the existing stable share id and hash-only token lookup.

Multipart uploads retain the `Content-Disposition` supplied to `CreateMultipartUpload` when the object is completed.

Shared objects always carry a suggested filename, including inline responses for later saving.
A usable custom `filename` wins; omitted, null, blank or unusable names use the object's basename.
Only an unusable basename falls back to `download`. Path components and control characters are
removed; Unicode names use RFC 8187 `filename*` with an ASCII `filename` fallback. Names and
extensions are never inferred from MIME types, storage paths or share tokens. Console downloads
honor a valid S3 response filename (`filename*` before `filename`) and otherwise use the object
basename. Ordinary S3 GET/HEAD continue to return stored Content-Disposition and explicit response
overrides. The management presign endpoint accepts its named response overrides for both GET and HEAD.

`GET /system` reports `api_addr`, `console_addr`, `api_public_url` and `console_public_url`. Administrator-only `GET /system/endpoints` returns resolved `api_url`, `console_url`, `console_enabled` and `issues` containing `code`, `setting`, and `message`. This reports configuration, not network reachability. The authenticated console shell checks it once per session and offers explicit refresh; affected transfers show an actionable error while other management remains usable.

OIDC console sign-in is configured at `GET`/`PUT /api/v1/settings/oidc` and tested at `POST /api/v1/settings/oidc/test`; all three require the administrator gate and set `Cache-Control: no-store`. `GET /settings/oidc` returns `{enabled, source, editable, display_name, issuer, client_id, has_client_secret, scopes, group_claim, allowed_groups, callback_url, revision}` and never the client secret or ciphertext. `source` is `environment` when any `CAIRN_OIDC_*` variable is present (in which case `editable` is false and `PUT` returns 409) and `database` otherwise. `PUT` accepts strict JSON `{enabled, display_name, issuer, client_id, client_secret?, scopes, group_claim, allowed_groups, revision}`: omitted/empty `client_secret` preserves the sealed value; a stale `revision` returns 409; validation requires an absolute HTTPS issuer (loopback HTTP allowed for local development), non-empty client id, unique scopes including `openid`, non-empty allowed groups when enabled, and a client secret (existing or newly supplied); an enabled save validates discovery and JWKS synchronously before writing and returns 502 on failure without changing state. The client secret is sealed with CRK1 under the master key, covered by the re-wrap stream, and never returned or logged. Each successful save atomically updates the revision and deletes all `oidc_sessions` rows in one Writer savepoint, then records the `UpdateOIDCConfig` activity entry. `POST /settings/oidc/test` accepts `{issuer?}` (defaulting to the effective issuer), performs bounded discovery/JWKS validation without using or revealing the secret, and returns `{ok, issuer, authorization_endpoint, token_endpoint, jwks_uri, scopes_supported}` or a sanitized 400/502 error. `callback_url` is the configured console origin plus `/api/v1/session/oidc/callback` (or the verified console request origin for local loopback); it is empty when an API-listener request cannot resolve a console origin.

The browser flow is public and console-listener-only. `GET /api/v1/session/oidc/status` returns
`{enabled, display_name}`, with sign-in disabled on read errors. `GET /api/v1/session/oidc/login`
starts Authorization Code + PKCE `S256`, with state and nonce in a short-lived sealed HttpOnly
`SameSite=Lax` flow cookie, and redirects to the authorization endpoint. The callback checks
the flow cookie and state, exchanges the code at the stored token endpoint using the client
authentication method selected during discovery (Section 14.8), verifies the ID-token signature,
issuer, audience/authorized party, times, and nonce, and checks the configured group claim
against `allowed_groups`. It resolves or provisions an active administrator keyed by
`(issuer, subject)`, creates an opaque revocable session, sets the ordinary session cookie, and
redirects to `/` or `/#/login?oidc_error=<fixed-code>`. Fixed codes are `not_configured`, `denied`,
`provider_error`, `state_invalid`, `exchange_failed`, `token_invalid`, `group_denied`,
`not_allowed`, `unavailable`, and `failed`. Raw provider errors, codes, tokens, claims, and
secrets are never returned or logged. The guarded transport rejects redirects, bounds time and
response sizes, requires HTTPS outside loopback development, and binds discovery to the exact
configured issuer.

### 22.3 Authentication and authorization of the control plane

Only a persistent-share **mint** response carries its absolute data-origin URL; later management
responses are capability-free. For raw console S3 operations, the presign endpoint mints or reuses a durable bucket-scoped temporary session, keeps its sealed signing secret server-side, and returns an exact SigV4 URL plus only the session's public key id and opaque token for reuse by the tab. The stored session policy combines that bucket boundary with every explicit Deny in the administrator's identity policy and aborts minting if the parent policy cannot be read or parsed. This flow never opens or exports the administrator's long-lived SigV4 secret.
The presign endpoint accepts `["if-none-match", "*"]` in `headers` for a `PUT` URL. The S3
client must send that signed condition, and the normal conditional write rejects an existing key.

The management API accepts explicit Bearer and header SigV4 credentials, rejecting presigned-query administration and scoped S3 sessions. Body-bearing SigV4 management requests require a matching SHA-256 payload header verified after bounded collection and before dispatch; streaming encodings are rejected. Bodyless requests can use the unsigned-payload convention. It uses the same authentication chain as the rest of the system, with the Bearer scheme being the natural fit for the CLI and any non-browser client, and it requires the administrator role for all operations, refusing members and anonymous requests. That role admission happens before the server polls or buffers a private-route request body. The unauthenticated sign-in document has a separate 4 KiB ceiling, and the public health and event-stream routes accept no body; administrator-authenticated management documents retain the general 8 MiB ceiling. A rejected private request with a declared body closes its HTTP/1 connection after the standard forbidden response so unread bytes cannot become the next request. The web console signs in once at `POST /session`, where the server validates the administrator credential and returns it as an **httpOnly, `Secure`, `SameSite=Strict` session cookie**; the browser then attaches that cookie automatically to every same-origin call, so the credential is never held in JavaScript-readable storage (closing the cross-site-scripting exfiltration surface a stored token would present). The cookie is honoured **only on the web-console listener** — the S3 data plane on the other port ignores it, even though cookies are not port-isolated. `SameSite=Strict` is defense in depth, not the complete request-forgery boundary: browser “site” identity ignores ports and commonly includes sibling subdomains. The sign-in POST itself, and every later state-changing request authenticated from the ambient cookie, must therefore carry exactly one `Origin` matching the externally visible control origin; a missing or mismatched origin is rejected before body collection or dispatch. Origin-binding sign-in prevents active data-origin content from replacing a victim's console identity with attacker-chosen credentials. Explicit `Authorization` clients do not spend ambient cookie authority and remain origin-independent. `GET /session` reports the current identity, so the application chooses the console or the login screen without ever reading the cookie, and `DELETE /session` signs out by expiring it. Local access-key login remains the break-glass path; OIDC sign-in instead sets the same cookie to an opaque prefixed OIDC session token whose domain-separated SHA-256 hash is stored in `oidc_sessions`. The adapter resolves OIDC cookies only on the console listener, verifies expiry and the current active-administrator state from metadata on every request, and deletes the row on `DELETE /session`; configuration saves revoke all OIDC sessions atomically, and user deactivation or deletion invalidates them immediately. Because the control plane can read and change everything, it is held to the same wire-security expectations as the rest of the system: it is served over TLS, whether terminated by Cairn or by a proxy, and credentials never traverse an untrusted hop in clear. Native TLS is authoritative. When a reverse proxy terminates TLS, its immediate peer IP/network must be present in `CAIRN_TRUSTED_PROXIES` and it must overwrite `Forwarded` with a validated `for=…;proto=https` chain or overwrite `X-Forwarded-Proto` with the single value `https`; only then does Cairn mark the cookie `Secure`. It must also preserve the external request authority (`Host` on HTTP/1 or `:authority` on HTTP/2), because the origin check combines that authority with the authenticated effective scheme; duplicate or conflicting authority representations fail closed. Headers from an untrusted peer, an unparseable chain, duplicate/conflicting protocol assertions, and unverifiable multi-valued `X-Forwarded-Proto` are ignored in the privilege-increasing direction. A direct loopback plaintext listener deliberately keeps a non-`Secure` cookie for local development.

---


## 23. Embedded web console

### 23.1 What it is and how it ships

Console sign-in preserves both credential strings exactly. A `403 ConsoleOriginMismatch` means
the browser origin did not match the verified external control origin, before credentials were
checked; a `403 AdministratorRequired` means valid credentials resolved to a non-administrator.
The console displays the server's specific message and must not infer either cause from HTTP 403
alone. Invalid credentials remain HTTP 401. Proxy origin checks and administrator admission are
independent checks and neither is relaxed to make sign-in succeed.

The sign-in form exposes stable username/password names and IDs with `username` and
`current-password` autocomplete hints. Submission reads the current form-control values, including
password-manager fills that emit no input/change event. Credential fields remain uncontrolled so
session-probe completion, error messages and password-visibility toggles cannot erase autofill.
When the public OIDC status is enabled, the login page also renders a secondary
`Sign in with <display name>` full-page link to `/api/v1/session/oidc/login`; local access-key
sign-in stays visible below it. Callback failures arrive as a fixed `oidc_error` hash-query code
and map to static friendly messages (`not_configured`, `denied`, `provider_error`, `state_invalid`,
`exchange_failed`, `token_invalid`, `group_denied`, `not_allowed`, `unavailable`, `failed`);
unknown values and raw query text are never rendered. If the status request fails, SSO stays hidden
and local sign-in is unaffected.

The management web console is a single-page application built with the React framework and its standard build toolchain, and it is compiled into the Cairn binary at build time so that a Cairn deployment is one binary that already contains its own management interface, with no separate web console service to deploy, host, or version-match. The built static assets, the markup, the script bundles, and the styles produced by the web console build are embedded into the binary through a compile-time asset-embedding mechanism that bakes the asset directory into the executable, and the server serves them from memory. This is the operator's stated requirement that the web console be installed and compiled into the binary itself and that management be possible through either the web console or the CLI, and it is satisfied by making the web console a build-time artifact of the same binary.

### 23.2 The build pipeline

Building Cairn with its web console is a two-stage process that the workspace orchestrates so that a normal release build produces a web console-containing binary. The first stage runs the Node toolchain to produce the optimised static asset bundle from the web console source. The second stage compiles the Rust binary with the asset-embedding step pulling that bundle into the executable. The orchestration caches the asset build so that Rust-only changes do not rebuild the web console and web console-only changes do not needlessly recompile unrelated Rust, which keeps the developer loop fast, and a build feature allows producing a binary without the embedded web console for cases that want a smaller artifact or a faster build, in which case the web console routes are simply absent. The result is reproducible: the same sources produce the same binary with the same embedded web console.

### 23.3 Serving and behaviour

The replication view groups all configured rules by destination and joins them to that target's
waiting, in-progress and failed counts. Work retained for old rules and legacy targets remains
visible. Disabled rules are explicit. A destination is only Healthy after a successful read with
an enabled rule and no outstanding work; failed reads are unavailable or stale, never empty
successes. The retained failure list is independent, capped at 100, and does not claim destination
convergence when empty. Full destination, key, version and error details are accessible to keyboard
and touch users. Refresh remains available without live events; bucket reads have a four-bucket
concurrency limit and destination rows are paginated in groups of 50.

The simple replication editor only changes a representable single enabled rule. Multiple rules,
unsupported options and unavailable configuration prevent Save/Remove; valid retry and resync
remain available. A fresh read before mutation checks that the document still matches the loaded
configuration, and single-rule edits preserve the existing role, rule identity and priority.
This is a client-side stale-edit check, not an atomic compare-and-swap extension to S3 configuration
writes; operators should serialize configuration edits across clients. Adding or deleting stored
replication targets is separate: that control-plane read-modify-write is compare-and-set against the
raw `ReplicationTargets` document snapshot and retries on a concurrent change (see
[`replication.md`](./replication.md)). Use the S3 API or CLI for
configurations the simple editor cannot represent.

The server serves the embedded single-page application under a management web console path, returning the application shell for client-side routes so that the framework's routing works on reload, and serving the script and style assets with appropriate caching headers since they are content-hashed by the build. The application is a client of the management API: it authenticates the operator, then renders the store overview with the storage and compression and replication figures, a bucket view for listing and creating buckets and editing their settings, a data browser for paging through objects and for uploading, downloading, deleting, and generating share URLs, a user-management view, an activity and audit view, and a replication-status view that surfaces lag and failures and offers retry. The navigation sidebar lets the operator expand the buckets entry into an inline accordion that lists the buckets and deep-links straight into each one's browser, so a named bucket is one click away without first loading the list. Control reads derived from object-index rows — the overview roll-ups, bucket detail totals, object paging, tag browsing, and destructive delete paths — drain the acknowledged-write overlay before consulting the index so a just-written object is visible or accounted for immediately. The data browser previews an object **in place**: selecting one opens a viewer that renders images, video, audio, PDF, Markdown, JSON, delimited data, and text or source directly in the console, with keyboard paging through the surrounding folder, so inspecting stored data no longer means downloading it. Rendering is confined to mechanisms that cannot execute the object's bytes as active content in the console's origin (Section 27): media through inert element contexts, PDF through a frame the server is forced to label `application/pdf` — which, with the `nosniff` the object surface always sends, routes an HTML-bodied object to the PDF viewer rather than the HTML parser — and textual types fetched and rendered as inert text, range-capped so a large object cannot be pulled into the page. Types with no safe or useful rendering fall back to an explicit download. The browser also deletes a whole folder by invoking the recursive prefix delete behind a confirmation that states the action is permanent. A dedicated metrics view charts API request volume over time with a one-day, one-week, two-week, or one-month range, alongside a breakdown by operation and the most active buckets, drawn from the request-metrics subsystem (Section 26.5). A Tags view lists every object tag in use across the buckets with its object count and drills into the objects carrying a chosen tag, and the object browser can filter its listing to a single tag (Section 17.2). The web console changes nothing that the API does not expose, so it carries no privileged logic of its own and remains a thin presentation over the control plane.

The previewer also extracts text from bounded DOCX, XLSX, and PPTX files. It reads package XML
without executing macros, formulas, or embedded content or fetching external links. This is a
partial text view; download the original for the full document, layout, and formatting. Inline PDF
responses carry compatible embedding headers only on successful data-origin previews and permit
framing by the signed console origin. Media playback depends on browser codec support.

Bucket Settings is one page with General, Data protection, Access, and Integrations sections.
The in-page links scroll to and focus each section heading. Each settings card keeps its own
save action. Moving between sections does not submit changes, and saving one card preserves
unsaved edits in other cards.

System → Authentication is the OIDC provider settings page. It loads `GET /settings/oidc` and shows
enabled state, display name, issuer, client id, write-only client secret (always blank on load;
`Secret saved` indicates presence and blank save preserves it), scopes, group claim, allowed groups,
and a read-only Callback URL with copy action. When `source` is `environment` the inputs are
disabled and Save is hidden with a banner naming `CAIRN_OIDC_*`; otherwise Save sends the loaded
`revision` (showing a reload action on 409), Test connection probes the draft issuer without a
secret, disabling asks for confirmation, and success/error feedback uses accessible status/alert
regions. The page is lazy-loaded like every other route and holds no privileged logic.

The bucket list renders at most 50 rows per page in API order. Its header checkbox selects only
that page; explicit selections persist across pages and the bulk-action count includes them all.
Refreshes remove selections for deleted buckets and clamp a now-empty final page. Pagination
bounds rendering, while the existing management endpoints still return the complete bucket list.

Each resource allows one active load per dependency generation and coalesce refresh bursts into
one pending reload. Refreshes retain displayed data; route/dependency changes reset it and invalidate
old results. Unmount drops pending reloads and prevents completed requests from publishing state.

### 23.4 Security posture of the web console

Because the web console is served by the same process and talks to the same admin-gated API, its security reduces to the API's: it requires an administrator session, it is served over TLS, and it is subject to the same audit logging for the actions it triggers. Every console document and embedded asset refuses framing with CSP `frame-ancestors 'none'` plus the legacy `X-Frame-Options: DENY`, so active content on the potentially same-site data origin cannot place an authenticated console underneath decoy controls. The web console authenticates with an **httpOnly session cookie** set at sign-in rather than a JavaScript-stored token, so a cross-site-scripting flaw cannot read the credential out of the page. `SameSite=Strict` keeps the cookie off cross-site requests, while the mandatory exact-`Origin` check on every unsafe cookie-authenticated request also blocks same-site cross-origin requests from the data port or a sibling data hostname. Serving the application from the same origin as the API supplies that provenance without cross-origin configuration. The web console exposes no secret material beyond what an administrator is entitled to see, with credentials shown once at creation and only hashes and ciphertext retained thereafter.

Raw S3 calls never use that cookie-bearing origin. The browser asks the management API for a short-lived exact data-origin URL, performs the request with ambient credentials omitted, and retains only the reusable non-signing session handle in memory. A signed console-origin marker grants CORS metadata only to the exact origin/request; it is not authorization, and the SigV4 session is still validated normally. Inline object content remains on the distinct API origin. The console CSP names that configured API origin only in `connect-src`, `img-src`, `media-src`, and `frame-src` (while script/style/object/base/form-action/frame-ancestors stay same-origin or locked down), and serves `Cross-Origin-Embedder-Policy: credentialless` so the signed, cookie-less API-origin image/video/audio/PDF previews load under cross-origin isolation without a CORP header on every object response. Console public shares are forced binary downloads with attachment, `nosniff`, no-store and restrictive CSP, so stored HTML or SVG cannot execute with the console cookie. Active object content also cannot persist as a data-origin network interceptor: Cairn rejects browser service-worker script fetches and gives every object/share response a maximum worker scope under a synthetic child of that exact request path, never the surrounding bucket directory or shared `/share/` namespace. A deployment proxy must retain this origin separation and these response headers.

---


## 24. Command-line interface

### 24.1 Role

The command-line interface is the terminal-first way to operate Cairn and is a first-class peer of the web console, not an afterthought. It serves two distinct purposes. For remote administration it is a client of the management API, so that an operator can do from a terminal or a script everything the web console offers, which suits automation and remote management. Remote commands use one `--api-endpoint` / `CAIRN_API_ENDPOINT` for both administration and object commands, defaulting to `http://127.0.0.1:7373`. For node-local operations that must run on the host and that operate directly on the data directory and the database, it provides commands that do not go through the API, because some operations are inherently local or must run when the server is not serving. Shipping both as subcommands of the same binary keeps the deployment a single artifact.

### 24.2 Remote administration commands

As an API client the CLI offers commands mirroring the management API: creating, listing, and removing buckets and force-emptying them; reading any bucket configuration aspect through `config get`, and writing the bucket policy through `config set` taking the document from a file so it can live in version control; managing users and rotating credentials; browsing and listing objects; uploading, downloading, and removing objects; and configuring replication targets, and viewing, retrying, and resyncing (backfilling existing objects into) replication — `replication resync <bucket> [--force] [--all-versions]` and `replication target add`. OIDC settings are managed with `cairn oidc status`, `cairn oidc set` (remote-admin `PUT`: enabled/display-name/issuer/client-id/scopes/group-claim/allowed-groups, with the client secret read from `--client-secret-file <path>` or `-` for stdin, never printed, and revision handled automatically unless supplied), and `cairn oidc test [--issuer URL]`; JSON output never includes the secret, and environment-managed 409s and revision conflicts are reported distinctly. It is configured by flags or the corresponding `CAIRN_*` environment variables giving the endpoint, access key, and secret key, and it can emit either human-readable output for interactive use or structured output for scripting, so it composes into automation.

The Linux node executable includes the client commands. Standalone macOS and Windows binaries link
the same client code and omit node-local commands. The client only needs network access to a
running node. Run `cairn --help`, or append `--help` to a command group. For routine object workflows:

```sh
cairn bucket ls
cairn object put reports quarterly.csv --file ./quarterly.csv --content-type text/csv
cairn object stat reports quarterly.csv --json
cairn object get reports quarterly.csv --output ./download.csv
```

`object stat`, `object get`, and `object delete` accept `--version-id`. Downloads to a file replace
the destination after the full body is received; downloads to stdout are raw object bytes.
`object put --json` returns the acknowledged ETag and version ID when supplied by the server.
`object delete --json` includes the version and indicates a delete marker when applicable.
The administrator `object ls` command returns one page; use `--limit` and the returned `--cursor`.
For scoped S3 users, call `s3 request` with `list-type=2` instead.

Use `cairn s3 request METHOD PATH` for supported S3 operations without a named subcommand and
`cairn api request METHOD PATH` for native management. Supply the path-style, percent-encoded
request target for S3 and a path relative to `/api/v1` for management. Both accept repeatable
`--header`, a streamed `--file` request body, and `--output` for the response.
`--show-headers` writes the response status and selected validated headers to
stderr: content length, recognized content types, ETag, delete marker and
Cairn request ID. It omits arbitrary metadata, redirects, cookies and unrecognized
values. Success bodies are raw S3 data/XML or management JSON. A failed request
exits nonzero with the HTTP status, a known diagnostic when available and a
validated request ID for [log correlation](observability.md#261-tracing-and-logging).
These commands keep Cairn Bearer authorization and use an
HTTPS or literal loopback HTTP origin. AWS STS and other workflows that require SigV4 still use a
standard S3 client. The [S3 operation matrix](s3-api-matrix.md) lists supported operations.

```sh
cairn s3 request GET '/reports?list-type=2&prefix=2026%2F&max-keys=50'
cairn s3 request GET '/reports?versions'
cairn api request GET /overview
```

### 24.3 Node-local commands

`healthcheck` reads the node configuration and probes its running S3 listener's `/readyz` without
acquiring the node lock or opening local metadata. It exits zero only for readiness, nonzero for
configuration, connection, TLS, HTTP or timeout failure, and stays silent on success. It is the
built-in container health command; listener selection and TLS pinning are specified in Section 31.1.

`storage-baseline <empty-backup-dir>` creates and validates an offline safety snapshot, classifies
the supported namespace through the metadata Writer, drains exact cleanup and completes coverage
before releasing legacy staging charges (Section 8.5.1). It supports the native single-SQLite
backup topology. An interrupted baseline blocks ordinary startup and reclaiming maintenance until
an explicit resume with a new empty backup destination succeeds. Full startup scans remain enabled.

The local commands run on the host against the data directory and database directly. They include the bootstrap command that ensures the single root administrator exists (the same identity `serve` seeds from `CAIRN_ROOT_ACCESS_KEY` / `CAIRN_ROOT_SECRET_KEY`) and prints its credentials — idempotent, so it never produces a second default admin; an integrity command that runs reconciliation on demand and, in its repair mode, resolves divergences such as rows whose blobs are missing, which is the recovery tool referenced by the durability and backup sections. Repair uses the same writer-level Object Lock gate as every API path: a retained or legally-held missing-blob row is preserved, counted as `protected_unresolved`, and makes the command fail so an operator must resolve the damaged protected version explicitly rather than silently erase WORM metadata. The local set also includes a backup command that performs the consistent snapshot procedure of Section 31 and its counterpart `restore <DIR>` command that places a snapshot into the data directory and runs reconciliation (ARCH 31.4); a `replication audit --before <ts> [--bucket] [--json] [--verify]` command that reads the durable per-version `replication_status` ledger directly; configuration validation that checks a configuration without starting the server; and the database migration that the server also runs at startup, exposed for operators who prefer to migrate explicitly. These commands are how an operator bootstraps, verifies, backs up, and repairs a deployment from the host shell, complementing the remote administration that the API-client commands provide.

`cairn user create` and `cairn user rotate` deliver their one-time credentials on stdout,
in human-readable form or with `--json`. Capture stdout as sensitive output. Failed
credential requests report only a fixed diagnostic and, when available, the HTTP status;
they do not echo response bodies or malformed credential fields.

### 24.4 Model Context Protocol over stdio

Run `cairn mcp` as a local child process of the MCP host. Set `CAIRN_API_ENDPOINT`
(an HTTPS origin, or a literal loopback HTTP origin) and pass `CAIRN_ACCESS_KEY` and
`CAIRN_SECRET_KEY` through the host's secret environment. `--api-endpoint`, `--access-key`, and
`--secret-key` override the corresponding variables. The command uses a running node;
it does not load the node configuration, open storage, or bind an MCP network listener.
The stdio transport serves MCP `2026-07-28` discovery and `2025-11-25` legacy initialization.
Protocol output is always JSON-RPC; `--json` is a CLI-only option. Each tool request is subject to
the configured Cairn identity's normal S3 or management API authorization.

The core catalog lists buckets, objects, versions and delete markers; creates and deletes empty
buckets; and inspects, tags or deletes an object or exact version. Object and version lists
default to 20 rows and accept up to 50; continue
with `next_cursor` under the same bucket and prefix. Bucket output is paged by name (`next_after`)
over the node's existing S3 bucket inventory. Each upstream response is bounded to 512 KiB;
oversized inventories fail without silent truncation. MCP accepts up to 64 KiB per request line
and up to eight concurrent requests to Cairn per child process.

For an administrator connection, set `CAIRN_MCP_EXPOSE_LINKS=true` to expose transfer URL and
persistent share creation. Transfer URLs are exact S3 `GET` or single `PUT` requests, with a
five-minute default and a one-hour maximum. Upload URLs are create-only: send the returned
`If-None-Match: *` header. Select `replace` to allow overwriting. Persistent Quick Shares use
forced attachment delivery, default to one hour, and are revocable by stable ID. Share expiry is capped at one day
through MCP. Link tools return live bearer URLs in their results; only enable them on clients
whose handling of tool output and transcripts you trust. Use a scoped member identity for routine
storage operations, and keep administrator sharing separate.

Transfer bytes directly with an HTTP/S3 client. Use the normal S3 multipart API or an S3 SDK's
multipart uploader for large files and resumable workflows. MCP imposes no file-size limit of its
own; the node's quotas, storage-format and transfer limits still apply (ARCH 9, 21, 28). Never
send file contents as base64 in tool arguments or results.

---
