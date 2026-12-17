// System → Authentication: OpenID Connect single sign-on for the console. Settings live in the
// database unless the node pins them with CAIRN_OIDC_* variables, in which case the form is
// read-only. The client secret is write-only: it is never loaded, prefilled, or echoed.

import { useId, useState, type FormEvent } from "react";
import { CircleCheck, Info } from "lucide-react";
import { ConfirmDialog } from "@/components/confirm-dialog";
import { CopyField } from "@/components/copy-field";
import { ErrorAlert } from "@/components/error-alert";
import { FieldError } from "@/components/field-error";
import { Page, PageHeader } from "@/components/page-header";
import { Alert, AlertDescription, AlertTitle } from "@/components/primitives/alert";
import { Button } from "@/components/primitives/button";
import { Card, CardContent } from "@/components/primitives/card";
import { Checkbox } from "@/components/primitives/checkbox";
import { Input } from "@/components/primitives/input";
import { Label } from "@/components/primitives/label";
import { Skeleton } from "@/components/primitives/skeleton";
import { Textarea } from "@/components/primitives/textarea";
import { StatusBadge } from "@/components/status-badge";
import { ApiError, api, errorMessage } from "@/lib/api";
import {
  boundedText,
  classifyOidcFailure,
  parseList,
  validateOidcDraft,
  type OidcDraft,
} from "@/lib/oidc";
import type { OidcSettings, OidcTestResult } from "@/lib/types";
import { useResource } from "@/lib/use-resource";

function toDraft(s: OidcSettings): OidcDraft {
  return {
    enabled: s.enabled,
    displayName: s.display_name,
    issuer: s.issuer,
    clientId: s.client_id,
    clientSecret: "",
    scopes: s.scopes.join(" "),
    groupClaim: s.group_claim,
    allowedGroups: s.allowed_groups.join("\n"),
  };
}

function failureOf(e: unknown): { status: number | undefined; message: string } {
  return e instanceof ApiError
    ? { status: e.status, message: e.message }
    : { status: undefined, message: "" };
}

function Field({
  id,
  label,
  hint,
  children,
}: {
  id: string;
  label: string;
  hint?: string;
  children: React.ReactNode;
}) {
  return (
    <div className="space-y-2">
      <Label htmlFor={id}>{label}</Label>
      {children}
      {hint ? (
        <p id={`${id}-hint`} className="text-xs text-muted-foreground">
          {hint}
        </p>
      ) : null}
    </div>
  );
}

function TestSummary({ result }: { result: OidcTestResult }) {
  const rows: [string, string][] = [
    ["Issuer", boundedText(result.issuer)],
    ["Authorization endpoint", boundedText(result.authorization_endpoint)],
    ["Token endpoint", boundedText(result.token_endpoint)],
    ["Keys (JWKS)", boundedText(result.jwks_uri)],
  ];
  const scopes = Array.isArray(result.scopes_supported)
    ? result.scopes_supported.slice(0, 20).map((s) => boundedText(s, 64)).filter(Boolean)
    : [];
  if (scopes.length > 0) rows.push(["Scopes offered", scopes.join(" ")]);
  return (
    <div role="status" className="rounded-md border bg-muted/30 p-3 text-[13px]">
      <p className="flex items-center gap-1.5 font-medium">
        <CircleCheck aria-hidden="true" className="size-4 text-success" />
        Connected to the identity provider.
      </p>
      <dl className="mt-2 grid gap-x-4 gap-y-1.5 sm:grid-cols-[max-content_1fr]">
        {rows.map(([k, v]) => (
          <div key={k} className="contents">
            <dt className="text-muted-foreground">{k}</dt>
            <dd className="min-w-0 break-all font-mono">{v}</dd>
          </div>
        ))}
      </dl>
    </div>
  );
}

function AuthenticationForm({
  settings,
  onSaved,
  onStale,
}: {
  settings: OidcSettings;
  onSaved: (next: OidcSettings) => void;
  /** The saved revision moved on elsewhere: load the latest and drop this draft. */
  onStale: () => Promise<void>;
}) {
  const uid = useId();
  const [draft, setDraft] = useState<OidcDraft>(() => toDraft(settings));
  const [saving, setSaving] = useState(false);
  const [testing, setTesting] = useState(false);
  const [confirmOff, setConfirmOff] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [conflict, setConflict] = useState(false);
  const [test, setTest] = useState<OidcTestResult | null>(null);
  const [testError, setTestError] = useState<string | null>(null);

  const locked = !settings.editable;
  const id = (name: string) => `${uid}-${name}`;
  const set = <K extends keyof OidcDraft>(key: K, value: OidcDraft[K]) => {
    setDraft((d) => ({ ...d, [key]: value }));
  };

  async function save() {
    setSaving(true);
    setError(null);
    setConflict(false);
    try {
      const next = await api.setOidcSettings({
        enabled: draft.enabled,
        display_name: draft.displayName.trim(),
        issuer: draft.issuer.trim(),
        client_id: draft.clientId.trim(),
        ...(draft.clientSecret ? { client_secret: draft.clientSecret } : {}),
        scopes: parseList(draft.scopes),
        group_claim: draft.groupClaim.trim(),
        allowed_groups: parseList(draft.allowedGroups),
        revision: settings.revision,
      });
      onSaved(next);
    } catch (e) {
      const { status, message } = failureOf(e);
      const kind = classifyOidcFailure(status, message);
      if (kind === "conflict") {
        setConflict(true);
        setError("These settings changed since you opened this page. Load the latest before saving.");
      } else if (kind === "managed") {
        setError("These settings are managed by the server's environment and can't be changed here.");
      } else {
        setError(errorMessage(e, "Couldn't save the sign-in settings."));
      }
    } finally {
      setSaving(false);
      setConfirmOff(false);
    }
  }

  function onSubmit(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    if (saving || locked) return;
    const problem = validateOidcDraft(draft, settings.has_client_secret);
    if (problem) {
      setError(problem);
      return;
    }
    setError(null);
    if (settings.enabled && !draft.enabled) {
      setConfirmOff(true);
      return;
    }
    void save();
  }

  async function runTest() {
    setTesting(true);
    setTest(null);
    setTestError(null);
    try {
      // A managed config is tested as-is; otherwise test the issuer being typed.
      const issuer = locked ? undefined : draft.issuer.trim() || undefined;
      setTest(await api.testOidcDiscovery(issuer));
    } catch (e) {
      setTestError(errorMessage(e, "Couldn't reach the identity provider."));
    } finally {
      setTesting(false);
    }
  }

  async function reloadLatest() {
    setError(null);
    setConflict(false);
    try {
      await onStale();
    } catch (e) {
      setError(errorMessage(e, "Couldn't load the latest settings."));
    }
  }

  const secretHint = locked
    ? "Managed by the server's environment."
    : settings.has_client_secret
      ? "A secret is saved. Leave blank to keep it, or type a new one to replace it."
      : "Required to enable single sign-on. It is stored encrypted and never shown again.";

  return (
    <form onSubmit={onSubmit} noValidate aria-busy={saving || undefined}>
      <Card className="gap-0">
        <CardContent className="space-y-6">
          {locked ? (
            <Alert>
              <Info aria-hidden="true" />
              <AlertTitle>Managed by the environment</AlertTitle>
              <AlertDescription>
                These settings come from CAIRN_OIDC_* variables on the server. Change them there and
                restart Cairn; they can't be edited here.
              </AlertDescription>
            </Alert>
          ) : null}

          <div className="flex items-start gap-3">
            <Checkbox
              id={id("enabled")}
              checked={draft.enabled}
              disabled={locked}
              onCheckedChange={(v) => set("enabled", v === true)}
              className="mt-0.5"
            />
            <div className="space-y-1">
              <Label htmlFor={id("enabled")}>Enable single sign-on</Label>
              <p className="text-xs text-muted-foreground">
                Adds a sign-in button to the login page. Access-key sign-in keeps working. Only
                members of the allowed groups can sign in, and they become administrators.
              </p>
            </div>
          </div>

          <div className="grid gap-4 sm:grid-cols-2">
            <Field id={id("name")} label="Display name" hint="Shown on the sign-in button.">
              <Input
                id={id("name")}
                value={draft.displayName}
                disabled={locked}
                maxLength={128}
                placeholder="Single sign-on"
                autoComplete="off"
                aria-describedby={`${id("name")}-hint`}
                onChange={(e) => set("displayName", e.target.value)}
              />
            </Field>
            <Field
              id={id("issuer")}
              label="Issuer URL"
              hint="The provider's base address, such as https://id.example.com."
            >
              <Input
                id={id("issuer")}
                type="url"
                value={draft.issuer}
                disabled={locked}
                placeholder="https://id.example.com"
                autoComplete="off"
                autoCapitalize="off"
                spellCheck={false}
                aria-describedby={`${id("issuer")}-hint`}
                onChange={(e) => set("issuer", e.target.value)}
              />
            </Field>
            <Field id={id("client")} label="Client ID">
              <Input
                id={id("client")}
                value={draft.clientId}
                disabled={locked}
                autoComplete="off"
                autoCapitalize="off"
                spellCheck={false}
                onChange={(e) => set("clientId", e.target.value)}
              />
            </Field>
            <div className="space-y-2">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <Label htmlFor={id("secret")}>Client secret</Label>
                <StatusBadge tone={settings.has_client_secret ? "positive" : "neutral"}>
                  {settings.has_client_secret ? "Secret saved" : "No secret saved"}
                </StatusBadge>
              </div>
              <Input
                id={id("secret")}
                type="password"
                value={draft.clientSecret}
                disabled={locked}
                placeholder={settings.has_client_secret ? "Saved — leave blank to keep" : ""}
                autoComplete="new-password"
                autoCapitalize="off"
                spellCheck={false}
                aria-describedby={`${id("secret")}-hint`}
                onChange={(e) => set("clientSecret", e.target.value)}
              />
              <p id={`${id("secret")}-hint`} className="text-xs text-muted-foreground">
                {secretHint}
              </p>
            </div>
            <Field
              id={id("scopes")}
              label="Scopes"
              hint="Separate with spaces. Must include openid and groups."
            >
              <Input
                id={id("scopes")}
                value={draft.scopes}
                disabled={locked}
                placeholder="openid profile email groups"
                autoComplete="off"
                autoCapitalize="off"
                spellCheck={false}
                aria-describedby={`${id("scopes")}-hint`}
                onChange={(e) => set("scopes", e.target.value)}
              />
            </Field>
            <Field
              id={id("claim")}
              label="Group claim"
              hint="The token claim that lists a user's groups."
            >
              <Input
                id={id("claim")}
                value={draft.groupClaim}
                disabled={locked}
                placeholder="groups"
                autoComplete="off"
                autoCapitalize="off"
                spellCheck={false}
                aria-describedby={`${id("claim")}-hint`}
                onChange={(e) => set("groupClaim", e.target.value)}
              />
            </Field>
          </div>

          <Field
            id={id("groups")}
            label="Allowed groups"
            hint="One group per line. A user needs at least one of these to sign in. Required when single sign-on is on."
          >
            <Textarea
              id={id("groups")}
              value={draft.allowedGroups}
              disabled={locked}
              rows={3}
              autoComplete="off"
              autoCapitalize="off"
              spellCheck={false}
              aria-describedby={`${id("groups")}-hint`}
              onChange={(e) => set("allowedGroups", e.target.value)}
            />
          </Field>

          <div>
            <CopyField label="Callback URL" value={settings.callback_url} />
            <p className="mt-1.5 text-xs text-muted-foreground">
              Register this as the redirect URI for the client in your identity provider.
            </p>
          </div>

          <div className="space-y-3 border-t pt-6">
            <FieldError>{error}</FieldError>
            {testError ? <FieldError>{testError}</FieldError> : null}
            {test ? <TestSummary result={test} /> : null}
            {testing ? (
              <p role="status" className="sr-only">
                Testing the connection…
              </p>
            ) : null}

            <div className="flex flex-wrap items-center gap-2">
              {locked ? null : (
                <Button type="submit" disabled={saving} aria-busy={saving}>
                  {saving ? "Saving…" : "Save changes"}
                </Button>
              )}
              {conflict ? (
                <Button type="button" variant="outline" onClick={() => void reloadLatest()}>
                  Load latest
                </Button>
              ) : null}
              <Button
                type="button"
                variant="outline"
                disabled={testing || saving}
                aria-busy={testing}
                onClick={() => void runTest()}
              >
                {testing ? "Testing…" : "Test connection"}
              </Button>
            </div>
            {locked ? null : (
              <p className="text-xs text-muted-foreground">
                Saving signs out everyone currently signed in with single sign-on.
                {draft.enabled ? " Saving also checks the connection to the provider." : ""}
              </p>
            )}
          </div>
        </CardContent>
      </Card>

      <ConfirmDialog
        open={confirmOff}
        onOpenChange={setConfirmOff}
        title="Turn off single sign-on?"
        description="The sign-in button will disappear and anyone signed in with single sign-on will be signed out. Access-key sign-in is not affected."
        confirmLabel="Turn off"
        destructive
        busy={saving}
        onConfirm={() => void save()}
      />
    </form>
  );
}

export function Authentication() {
  const { data, error, loading, refresh } = useResource(api.getOidcSettings, []);
  // After a save or a "load latest", the freshest settings replace what the resource loaded, and
  // the form remounts (key) so its draft starts from them with the secret field empty.
  const [current, setCurrent] = useState<{ settings: OidcSettings; saved: boolean; n: number } | null>(null);
  const settings = current?.settings ?? data;

  return (
    <Page>
      <PageHeader
        title="Authentication"
        description="Let administrators sign in to the console through an OpenID Connect identity provider."
      />

      {error && !settings ? (
        <ErrorAlert
          title="Could not load the authentication settings"
          message={error}
          onRetry={refresh}
        />
      ) : null}

      {loading && !settings ? (
        <div>
          <p className="sr-only" role="status">
            Loading authentication settings…
          </p>
          <Skeleton className="h-96 rounded-lg" aria-hidden="true" />
        </div>
      ) : settings ? (
        <AuthenticationFormWithNotice
          key={`${settings.source}:${settings.revision}:${current?.n ?? 0}`}
          settings={settings}
          justSaved={current?.saved === true}
          onSaved={(next) => setCurrent((c) => ({ settings: next, saved: true, n: (c?.n ?? 0) + 1 }))}
          onStale={async () => {
            const latest = await api.getOidcSettings();
            setCurrent((c) => ({ settings: latest, saved: false, n: (c?.n ?? 0) + 1 }));
          }}
        />
      ) : null}
    </Page>
  );
}

// Shows the "saved" confirmation after the form remounts with the new revision.
function AuthenticationFormWithNotice({
  settings,
  justSaved,
  onSaved,
  onStale,
}: {
  settings: OidcSettings;
  justSaved: boolean;
  onSaved: (next: OidcSettings) => void;
  onStale: () => Promise<void>;
}) {
  return (
    <>
      {justSaved ? (
        <p role="status" className="mb-4 flex items-center gap-1.5 text-[13px]">
          <CircleCheck aria-hidden="true" className="size-4 text-success" />
          Settings saved. Anyone signed in with single sign-on was signed out.
        </p>
      ) : null}
      <AuthenticationForm settings={settings} onSaved={onSaved} onStale={onStale} />
    </>
  );
}
