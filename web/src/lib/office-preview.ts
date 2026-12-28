// Read only the small, known XML parts needed for an inert Office text preview.
// Do not follow package relationships, fetch external resources, or render XML as markup.
export const OFFICE_MAX_BYTES = 8 * 1024 * 1024;
const MAX_PART_BYTES = 2 * 1024 * 1024;
const MAX_ENTRIES = 2048;

interface Entry {
  method: number;
  offset: number;
  compressed: number;
  expanded: number;
}

function invalid(): never {
  throw new Error("Unsupported or damaged Office file.");
}

function packageReader(buffer: ArrayBuffer) {
  if (buffer.byteLength > OFFICE_MAX_BYTES) invalid();
  const view = new DataView(buffer);
  const u16 = (at: number) => view.getUint16(at, true);
  const u32 = (at: number) => view.getUint32(at, true);
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let end = buffer.byteLength - 22;
  while (end >= Math.max(0, buffer.byteLength - 65557)) {
    if (u32(end) === 0x06054b50 && end + 22 + u16(end + 20) === buffer.byteLength) break;
    end--;
  }
  if (end < Math.max(0, buffer.byteLength - 65557) || u16(end + 4) || u16(end + 6)) invalid();
  const count = u16(end + 10);
  const directory = u32(end + 16);
  if (count > MAX_ENTRIES || count !== u16(end + 8) || directory + u32(end + 12) !== end) invalid();
  const entries = new Map<string, Entry>();
  let at = directory;
  for (let i = 0; i < count; i++) {
    if (at + 46 > end || u32(at) !== 0x02014b50) invalid();
    const nameLength = u16(at + 28);
    const next = at + 46 + nameLength + u16(at + 30) + u16(at + 32);
    if (next > end || u16(at + 34)) invalid();
    const name = decoder.decode(new Uint8Array(buffer, at + 46, nameLength));
    if (entries.has(name) || (u16(at + 8) & 1)) invalid();
    entries.set(name, {
      method: u16(at + 10), compressed: u32(at + 20),
      expanded: u32(at + 24), offset: u32(at + 42),
    });
    at = next;
  }
  if (at !== end) invalid();
  let budget = OFFICE_MAX_BYTES;
  return {
    names: [...entries.keys()],
    async xml(name: string): Promise<Document | null> {
      const entry = entries.get(name);
      if (!entry) return null;
      const { offset, compressed, expanded, method } = entry;
      if (expanded > Math.min(MAX_PART_BYTES, budget) || offset + 30 > directory
          || u32(offset) !== 0x04034b50 || u16(offset + 8) !== method) invalid();
      const data = offset + 30 + u16(offset + 26) + u16(offset + 28);
      if (data + compressed > directory) invalid();
      const bytes = new Uint8Array(buffer, data, compressed);
      let output = bytes;
      if (method === 8) {
        output = new Uint8Array(expanded);
        const reader = new Blob([bytes]).stream()
          .pipeThrough(new DecompressionStream("deflate-raw")).getReader();
        let written = 0;
        try {
          for (;;) {
            const { done, value } = await reader.read();
            if (done) break;
            if (written + value.length > expanded) invalid();
            output.set(value, written);
            written += value.length;
          }
          if (written !== expanded) invalid();
        } finally {
          await reader.cancel().catch(() => undefined);
          reader.releaseLock();
        }
      } else if (method !== 0 || compressed !== expanded) {
        invalid();
      }
      budget -= expanded;
      const xml = decoder.decode(output);
      if (/<!DOCTYPE|<!ENTITY/i.test(xml)) invalid();
      const document = new DOMParser().parseFromString(xml, "application/xml");
      if (document.getElementsByTagName("parsererror").length) invalid();
      return document;
    },
  };
}

function elements(node: Document | Element, name: string): Element[] {
  return Array.from(node.getElementsByTagNameNS("*", name));
}

function textRuns(node: Element, limit = 512): string {
  let text = "";
  for (const run of node.getElementsByTagNameNS("*", "t")) {
    text += (run.textContent ?? "").slice(0, limit - text.length);
    if (text.length >= limit) return `${text}…`;
  }
  return text;
}

function numberedParts(names: string[], pattern: RegExp): [name: string, number: number][] {
  return names.flatMap((name): [string, number][] => {
    const match = pattern.exec(name);
    return match ? [[name, Number(match[1])]] : [];
  }).sort((a, b) => a[1] - b[1]).slice(0, 12);
}

export async function officePreview(buffer: ArrayBuffer, key: string): Promise<string> {
  const parts = packageReader(buffer);
  const ext = key.split(".").pop()?.toLowerCase();
  if (ext === "docx") {
    const doc = await parts.xml("word/document.xml");
    if (!doc) invalid();
    return elements(doc, "p").slice(0, 1000).map((paragraph) => textRuns(paragraph)).join("\n");
  }
  if (ext === "pptx") {
    const slides = numberedParts(parts.names, /^ppt\/slides\/slide(\d+)\.xml$/);
    if (!slides.length) invalid();
    const output: string[] = [];
    for (const [name, number] of slides) {
      const slide = await parts.xml(name);
      if (!slide) invalid();
      const text = elements(slide, "p").slice(0, 100).map((paragraph) => textRuns(paragraph));
      output.push(`Slide ${number}\n${text.filter(Boolean).join("\n")}`);
    }
    return output.join("\n\n");
  }
  if (ext !== "xlsx") invalid();
  const sheets = numberedParts(parts.names, /^xl\/worksheets\/sheet(\d+)\.xml$/);
  if (!sheets.length) invalid();
  const strings = await parts.xml("xl/sharedStrings.xml");
  const values = strings ? elements(strings, "si") : [];
  const output: string[] = [];
  for (const [name, number] of sheets) {
    const sheet = await parts.xml(name);
    if (!sheet) invalid();
    const rows = elements(sheet, "row").slice(0, 100).map((row) => {
      const cells: string[] = [];
      for (const cell of elements(row, "c").slice(0, 20)) {
        const column = /^([A-Z]{1,3})\d+$/.exec(cell.getAttribute("r") ?? "")?.[1];
        const index = column
          ? [...column].reduce((n, letter) => n * 26 + letter.charCodeAt(0) - 64, 0) - 1
          : cells.length;
        if (index >= 20) continue;
        const value = elements(cell, "v")[0]?.textContent ?? "";
        const type = cell.getAttribute("t");
        const shared = type === "s" && /^\d+$/.test(value) ? values[Number(value)] : undefined;
        cells[index] = type === "inlineStr" ? textRuns(cell, 160)
          : shared ? textRuns(shared, 160)
          : type === "s" ? "" : value.slice(0, 160);
      }
      return cells.join("\t");
    });
    output.push(`Sheet ${number}\n${rows.join("\n")}`);
  }
  return output.join("\n\n");
}
