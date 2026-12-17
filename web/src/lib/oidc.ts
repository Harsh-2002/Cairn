// Pure helpers for OpenID Connect sign-in: the fixed, friendly copy for sign-in failure codes, list
// parsing for the settings form, and client-side checks that mirror (never replace) the server's
// validation. No imports, so the node test runner can load it directly.

/** The only failure codes the server may put in `oidc_error`. Anything else maps to a generic line. */
const LOGIN_ERRORS: Record<string, string> = {
  not_configured: "Single sign-on isn't set up on this server. Use your access key instead.",
  denied: "Sign-in was cancelled or refused by the identity provider.",
  provider_error: "The identity provider reported a problem. Try again in a moment.",
  state_invalid: "That sign-in attempt expired or was not started here. Start again.",
  exchange_failed: "Couldn't complete sign-in with the identity provider. Try again.",
  token_invalid: "The identity provider's response couldn't be verified.",
  group_denied: "Your account isn't in a group that's allowed to use this console.",
  not_allowed: "This account isn't allowed to sign in to the console.",
  unavailable: "The identity provider couldn't be reached. Try again in a moment.",
  failed: "Single sign-on failed. Try again or use your access key.",
};

/**
 * Friendly, static text for an `oidc_error` value. Returns null when there was no value, and the
 * generic failure line for anything unrecognised — the raw value is never echoed.
 */
export function oidcLoginError(code: string | null | undefined): string | null {
  if (code === null || code === undefined || code === "") return null;
  return Object.hasOwn(LOGIN_ERRORS, code) ? LOGIN_ERRORS[code] : LOGIN_ERRORS.failed;
}

/** A usable button label: the provider's display name, or a neutral default when empty. */
export function oidcDisplayName(name: string | null | undefined): string {
  const trimmed = (name ?? "").trim();
  return trimmed || "Single sign-on";
}

/** Split free text on whitespace/commas, dropping blanks and duplicates but keeping order. */
export function parseList(text: string): string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const part of text.split(/[\s,]+/)) {
    if (part && !seen.has(part)) {
      seen.add(part);
      out.push(part);
    }
  }
  return out;
}

/** The editable fields of the settings form, as typed. */
export interface OidcDraft {
  enabled: boolean;
  displayName: string;
  issuer: string;
  clientId: string;
  clientSecret: string;
  scopes: string;
  groupClaim: string;
  allowedGroups: string;
}

/**
 * The first problem a form can catch before a round trip, or null. The server remains the authority
 * (it also validates discovery); this only avoids obvious failed saves.
 */
export function validateOidcDraft(draft: OidcDraft, hasSavedSecret: boolean): string | null {
  const scopes = parseList(draft.scopes);
  if (scopes.length > 16) return "Use at most 16 scopes.";
  if (parseList(draft.allowedGroups).length > 64) return "Allow at most 64 groups.";
  if (draft.displayName.trim().length > 128) return "Display name must be 128 characters or fewer.";
  if (!draft.enabled) return null;
  if (!draft.issuer.trim()) return "Enter the issuer URL.";
  if (!/^https?:\/\/\S+$/i.test(draft.issuer.trim())) {
    return "The issuer URL must start with https:// (or http:// for a local provider).";
  }
  if (!draft.clientId.trim()) return "Enter the client ID.";
  if (!draft.clientSecret && !hasSavedSecret) return "Enter the client secret.";
  if (!scopes.includes("openid")) return "Scopes must include openid.";
  if (!scopes.includes("groups")) return "Scopes must include groups so group membership is returned.";
  if (!draft.groupClaim.trim()) return "Enter the group claim name.";
  if (parseList(draft.allowedGroups).length === 0) {
    return "Add at least one allowed group; nobody can sign in with an empty list.";
  }
  return null;
}

export type OidcFailure = "conflict" | "managed" | "other";

/** Classify a failed settings request by status and server text, without exposing either. */
export function classifyOidcFailure(status: number | undefined, message: string): OidcFailure {
  if (status !== 409) return "other";
  return /CAIRN_OIDC|environment/i.test(message) ? "managed" : "conflict";
}

/** Keep a server-supplied string short and single-line before showing it in the endpoint summary. */
export function boundedText(value: unknown, max = 300): string {
  const text = typeof value === "string" ? value.replace(/\s+/g, " ").trim() : "";
  return text.length > max ? `${text.slice(0, max)}…` : text;
}
