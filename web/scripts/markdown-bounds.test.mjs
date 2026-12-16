import assert from "node:assert/strict";
import { test } from "node:test";
import { parseInline } from "../src/lib/markdown-inline.ts";

function textOf(nodes) {
  return nodes
    .map((node) => {
      switch (node.kind) {
        case "text":
          return node.value;
        case "code":
          return node.value;
        case "image":
          return node.alt || node.src;
        case "link":
        case "strong":
        case "em":
          return textOf(node.children);
      }
    })
    .join("");
}

test("inline tokens cover the supported markdown subset", () => {
  const nodes = parseInline("hi `code` **bold** _em_ [site](https://example.test) ![alt](x.png)");
  const kinds = nodes.map((n) => n.kind);
  assert.deepEqual(kinds, ["text", "code", "text", "strong", "text", "em", "text", "link", "text", "image"]);
  assert.equal(textOf(nodes), "hi code bold em site alt");
  const link = nodes.find((n) => n.kind === "link");
  assert.equal(link.href, "https://example.test");
});

test("unsafe links remain literal text", () => {
  const nodes = parseInline("[x](javascript:alert(1))");
  assert.equal(nodes.every((n) => n.kind === "text"), true);
  assert.equal(textOf(nodes), "[x](javascript:alert(1))");
});

test("adversarial delimiter runs stay bounded", () => {
  for (const marker of ["[", "*", "_", "`", "**a"]) {
    const input = marker.repeat(65536);
    const start = performance.now();
    const nodes = parseInline(input);
    const elapsed = performance.now() - start;
    assert.ok(nodes.length > 0);
    if (marker === "[" || marker === "`") {
      assert.equal(textOf(nodes), input, `${marker} must preserve literal text`);
    }
    assert.ok(elapsed < 1000, `${marker} took ${elapsed.toFixed(1)} ms`);
  }
});
