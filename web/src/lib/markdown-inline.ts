// Pure inline Markdown tokenizer for the safe preview renderer. It returns structural tokens only
// (no HTML, no React) and performs bounded work: every delimiter search charges its scanned
// distance to a per-document budget, so adversarial input cannot trigger quadratic regex scans
// (CON-09). When the budget is exhausted the remaining text is emitted literally.

export type InlineNode =
  | { kind: "text"; value: string }
  | { kind: "code"; value: string }
  | { kind: "strong"; children: InlineNode[] }
  | { kind: "em"; children: InlineNode[] }
  | { kind: "link"; href: string; children: InlineNode[] }
  | { kind: "image"; alt: string; src: string };

const SAFE_LINK = /^(https?:\/\/|mailto:)/i;
const MAX_BUDGET = 8_000_000;

interface Budget {
  remaining: number;
}

function findChar(
  text: string,
  ch: string,
  from: number,
  budget: Budget,
): number | null {
  const found = text.indexOf(ch, from);
  const distance = (found < 0 ? text.length : found) - from;
  budget.remaining -= distance + 1;
  if (budget.remaining < 0) {
    return null;
  }
  return found < 0 ? null : found;
}

function findDouble(
  text: string,
  ch: string,
  from: number,
  budget: Budget,
): number | null {
  let cursor = from;
  while (cursor < text.length - 1) {
    const found = text.indexOf(ch, cursor);
    if (found < 0) {
      budget.remaining -= text.length - cursor + 1;
      return null;
    }
    budget.remaining -= found - cursor + 1;
    if (budget.remaining < 0) {
      return null;
    }
    if (text[found + 1] === ch) {
      return found;
    }
    cursor = found + 1;
  }
  return null;
}

function parseInlineWith(text: string, budget: Budget): InlineNode[] {
  const out: InlineNode[] = [];
  let buf = "";
  const flush = () => {
    if (buf) {
      out.push({ kind: "text", value: buf });
      buf = "";
    }
  };
  const push = (node: InlineNode) => {
    flush();
    out.push(node);
  };

  for (let i = 0; i < text.length; ) {
    if (budget.remaining <= 0) {
      buf += text.slice(i);
      break;
    }
    const ch = text[i];

    if (ch === "`") {
      const end = findChar(text, "`", i + 1, budget);
      if (end !== null && end > i + 1) {
        push({ kind: "code", value: text.slice(i + 1, end) });
        i = end + 1;
        continue;
      }
      buf += ch;
      i++;
      continue;
    }

    if (ch === "!" && text[i + 1] === "[") {
      const close = findChar(text, "]", i + 2, budget);
      if (close !== null && text[close + 1] === "(") {
        const end = findChar(text, ")", close + 2, budget);
        if (end !== null) {
          const src = text.slice(close + 2, end);
          if (src.length > 0) {
            push({ kind: "image", alt: text.slice(i + 2, close), src });
            i = end + 1;
            continue;
          }
        }
      }
      buf += ch;
      i++;
      continue;
    }

    if (ch === "[") {
      const close = findChar(text, "]", i + 1, budget);
      if (close !== null && close > i + 1 && text[close + 1] === "(") {
        const end = findChar(text, ")", close + 2, budget);
        if (end !== null) {
          const inner = text.slice(close + 2, end);
          budget.remaining -= inner.length;
          const match = /^([^)\s]+)(?:\s+"[^"]*")?$/.exec(inner);
          if (match && SAFE_LINK.test(match[1])) {
            push({
              kind: "link",
              href: match[1],
              children: parseInlineWith(text.slice(i + 1, close), budget),
            });
            i = end + 1;
            continue;
          }
        }
      }
      buf += ch;
      i++;
      continue;
    }

    if (ch === "*" || ch === "_") {
      if (text[i + 1] === ch) {
        const end = findDouble(text, ch, i + 3, budget);
        if (end !== null) {
          push({
            kind: "strong",
            children: parseInlineWith(text.slice(i + 2, end), budget),
          });
          i = end + 2;
          continue;
        }
      } else {
        const end = findChar(text, ch, i + 2, budget);
        if (end !== null) {
          push({
            kind: "em",
            children: parseInlineWith(text.slice(i + 1, end), budget),
          });
          i = end + 1;
          continue;
        }
      }
      buf += ch;
      i++;
      continue;
    }

    buf += ch;
    i++;
  }
  flush();
  return out;
}

/** Parse inline Markdown into tokens with bounded linear work. */
export function parseInline(text: string): InlineNode[] {
  return parseInlineWith(text, {
    remaining: Math.min(MAX_BUDGET, text.length * 8 + 1024),
  });
}
