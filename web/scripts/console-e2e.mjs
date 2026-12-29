// Browser-level console smoke and accessibility coverage. Run against a disposable Cairn node:
// CAIRN_E2E_CONSOLE_URL=http://127.0.0.1:7374 CAIRN_E2E_ACCESS_KEY=... \
// CAIRN_E2E_SECRET_KEY=... npm run e2e

import axe from "axe-core";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm, readdir, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

const baseUrl = process.env.CAIRN_E2E_CONSOLE_URL;
const accessKey = process.env.CAIRN_E2E_ACCESS_KEY;
const secretKey = process.env.CAIRN_E2E_SECRET_KEY;
const chromeBin = process.env.CHROME_BIN ?? "google-chrome";

if (!baseUrl || !accessKey || !secretKey) {
  throw new Error(
    "CAIRN_E2E_CONSOLE_URL, CAIRN_E2E_ACCESS_KEY, and CAIRN_E2E_SECRET_KEY are required",
  );
}

const profileDir = await mkdtemp(join(tmpdir(), "cairn-console-e2e-"));
const chrome = spawn(
  chromeBin,
  [
    "--headless=new",
    "--disable-gpu",
    "--disable-dev-shm-usage",
    "--no-first-run",
    "--no-default-browser-check",
    "--remote-debugging-port=0",
    `--user-data-dir=${profileDir}`,
    "about:blank",
  ],
  { stdio: ["ignore", "ignore", "pipe"] },
);

function debuggerUrl() {
  return new Promise((resolve, reject) => {
    let output = "";
    const timer = setTimeout(() => {
      chrome.kill("SIGKILL");
      reject(new Error(`Chrome did not expose DevTools within 30 seconds: ${output}`));
    }, 30_000);
    chrome.stderr.setEncoding("utf8");
    chrome.stderr.on("data", (chunk) => {
      output += chunk;
      const match = output.match(/DevTools listening on (ws:\/\/[^\s]+)/);
      if (match) {
        clearTimeout(timer);
        resolve(match[1]);
      }
    });
    chrome.once("exit", (code) => {
      clearTimeout(timer);
      reject(new Error(`Chrome exited before DevTools was ready (${code}): ${output}`));
    });
    chrome.once("error", (error) => {
      clearTimeout(timer);
      reject(error);
    });
  });
}

const browserWsUrl = new URL(await debuggerUrl().catch(async (error) => {
  await rm(profileDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
  throw error;
}));
const target = await fetch(
  `http://${browserWsUrl.host}/json/new?${encodeURIComponent(baseUrl)}`,
  { method: "PUT" },
).then((response) => response.json());
const socket = new WebSocket(target.webSocketDebuggerUrl);
await new Promise((resolve, reject) => {
  socket.addEventListener("open", resolve, { once: true });
  socket.addEventListener("error", reject, { once: true });
});

let sequence = 0;
const pending = new Map();
const browserErrors = [];
socket.addEventListener("message", (event) => {
  const message = JSON.parse(event.data);
  if (message.id) {
    const waiter = pending.get(message.id);
    if (!waiter) return;
    pending.delete(message.id);
    if (message.error) waiter.reject(new Error(message.error.message));
    else waiter.resolve(message.result);
    return;
  }
  if (message.method === "Runtime.exceptionThrown") {
    browserErrors.push(message.params.exceptionDetails.text);
  }
  if (
    message.method === "Runtime.consoleAPICalled" &&
    ["error", "assert"].includes(message.params.type)
  ) {
    browserErrors.push(
      message.params.args.map((arg) => arg.value ?? arg.description ?? "console error").join(" "),
    );
  }
});

function command(method, params = {}) {
  return new Promise((resolve, reject) => {
    const id = ++sequence;
    pending.set(id, { resolve, reject });
    socket.send(JSON.stringify({ id, method, params }));
  });
}

async function evaluate(expression) {
  const result = await command("Runtime.evaluate", {
    expression,
    awaitPromise: true,
    returnByValue: true,
  });
  if (result.exceptionDetails) {
    throw new Error(result.exceptionDetails.exception?.description ?? result.exceptionDetails.text);
  }
  return result.result.value;
}

async function waitFor(expression, description, timeoutMs = 12_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await evaluate(expression)) return;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error(`Timed out waiting for ${description}`);
}

async function request(method, path, body) {
  const result = await evaluate(`(async () => {
    const response = await fetch(${JSON.stringify(`/api/v1${path}`)}, {
      method: ${JSON.stringify(method)},
      headers: { "Content-Type": "application/json" },
      credentials: "same-origin",
      body: ${body === undefined ? "undefined" : JSON.stringify(JSON.stringify(body))},
    });
    const text = await response.text();
    return { status: response.status, value: text ? JSON.parse(text) : null };
  })()`);
  if (result.status < 200 || result.status >= 300) {
    throw new Error(`${method} ${path} failed (${result.status}): ${JSON.stringify(result.value)}`);
  }
  return result.value;
}

async function accessibilityViolations() {
  return evaluate(`axe.run(document, {
    resultTypes: ["violations"],
  }).then((result) => result.violations.map((violation) => ({
    id: violation.id,
    impact: violation.impact,
    targets: violation.nodes.map((node) => node.target.join(" ")),
  })))`);
}

async function inspectRoute({ path, heading, title }) {
  await evaluate(`location.hash = ${JSON.stringify(`#${path}`)}`);
  await waitFor(
    `document.querySelector("h1")?.textContent?.trim() === ${JSON.stringify(heading)}`,
    `${path} heading`,
  );
  await waitFor(`document.title === ${JSON.stringify(`${title} — Cairn`)}`, `${path} title`);
  // Audit the settled state, not the deliberately translucent frames of the 240 ms route entrance.
  await new Promise((resolve) => setTimeout(resolve, 300));

  const integrity = await evaluate(`(() => {
    const visible = (element) => {
      const style = getComputedStyle(element);
      const box = element.getBoundingClientRect();
      return style.visibility !== "hidden" && style.display !== "none" && box.width > 0 && box.height > 0;
    };
    const ids = [...document.querySelectorAll("[id]")].map((element) => element.id);
    const duplicateIds = [...new Set(ids.filter((id, index) => ids.indexOf(id) !== index))];
    return {
      duplicateIds,
      horizontalOverflow: document.documentElement.scrollWidth - ${viewportWidth},
      routeError: document.body.textContent.includes("Page unavailable"),
      mainCount: [...document.querySelectorAll("main")].filter(visible).length,
    };
  })()`);
  if (integrity.duplicateIds.length) {
    throw new Error(`${path} has duplicate ids: ${integrity.duplicateIds.join(", ")}`);
  }
  if (integrity.horizontalOverflow > 1) {
    throw new Error(`${path} overflows horizontally by ${integrity.horizontalOverflow}px`);
  }
  if (integrity.routeError || integrity.mainCount !== 1) {
    throw new Error(`${path} did not render one healthy main region`);
  }

  const violations = await accessibilityViolations();
  if (violations.length) {
    throw new Error(`${path} accessibility violations: ${JSON.stringify(violations)}`);
  }
}

async function clickElement(expression) {
  const point = await evaluate(`(() => {
    const element = ${expression};
    element.scrollIntoView({ block: "center" });
    const box = element.getBoundingClientRect();
    return { x: box.x + box.width / 2, y: box.y + box.height / 2 };
  })()`);
  await command("Input.dispatchMouseEvent", { type: "mousePressed", button: "left", clickCount: 1, ...point });
  await command("Input.dispatchMouseEvent", { type: "mouseReleased", button: "left", clickCount: 1, ...point });
}

async function clickText(selector, text) {
  const match = `[...document.querySelectorAll(${JSON.stringify(selector)})].find(el => el.textContent.trim() === ${JSON.stringify(text)})`;
  await waitFor(`!!(${match})`, `${text} control`);
  await clickElement(`(${match})`);
}

async function selectLabeled(label, option) {
  await clickElement(`document.getElementById([...document.querySelectorAll("label")].find(el => el.textContent === ${JSON.stringify(label)}).htmlFor)`);
  await clickText('[role="option"]', option);
  await waitFor('!document.querySelector(\'[role="listbox"]\')', "selection menu closed");
}
function fixturePdf() {
  const stream = "BT /F1 14 Tf 40 80 Td (Cairn PDF preview) Tj ET";
  const objects = [
    "<< /Type /Catalog /Pages 2 0 R >>",
    "<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
    "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 200 120] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
    "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    `<< /Length ${stream.length} >>\nstream\n${stream}\nendstream`,
  ];
  let pdf = "%PDF-1.4\n";
  const offsets = objects.map((object, index) => {
    const offset = pdf.length;
    pdf += `${index + 1} 0 obj\n${object}\nendobj\n`;
    return `${offset}`.padStart(10, "0") + " 00000 n \n";
  });
  return `${pdf}xref\n0 6\n0000000000 65535 f \n${offsets.join("")}trailer\n<< /Size 6 /Root 1 0 R >>\nstartxref\n${pdf.length}\n%%EOF\n`;
}
// One DEFLATE-compressed word/document.xml part containing a synthetic paragraph.
const officeFixture = "UEsDBBQAAAAIANSSnF0roa5+fgAAAKYAAAARAAAAd29yZC9kb2N1bWVudC54bWxFzkEOwiAQBdCrkB7AaVy4IMjGA3gGhKElKcxkQNHbW+rCzfuZ/PxkTNeB/DNjaeqdt1J1v05ra6wBql8xu3oixrJ3kSS7tp+yQCcJLOSx1lSWvMF5ni+QXSqTNV0/KHxG8kAGzd5ckqLuMSaPigVfCbuB0QzlkA9/a/h/Zr9QSwECFAMUAAAACADUkpxdK6Gufn4AAACmAAAAEQAAAAAAAAAAAAAAgAEAAAAAd29yZC9kb2N1bWVudC54bWxQSwUGAAAAAAEAAQA/AAAArQAAAAAA";

let viewportWidth = 1440;
let bucketName;
let userId;
try {
  await command("Page.enable");
  await command("Runtime.enable");
  await command("Network.enable");
  await command("Emulation.setDeviceMetricsOverride", {
    width: 1440,
    height: 1000,
    deviceScaleFactor: 1,
    mobile: false,
  });
  await waitFor("document.readyState === 'complete'", "initial page load");
  await waitFor("document.querySelector('h1')?.textContent?.includes('Sign in')", "login page");
  await waitFor("document.title === 'Sign in — Cairn'", "login title");
  await evaluate(axe.source);
  const loginViolations = await accessibilityViolations();
  if (loginViolations.length) {
    throw new Error(`login accessibility violations: ${JSON.stringify(loginViolations)}`);
  }

  await request("POST", "/session", { access_key: accessKey, secret_key: secretKey });
  await evaluate(`location.hash = "#/overview"; location.reload();`);
  await waitFor("document.querySelector('h1')?.textContent?.trim() === 'Overview'", "signed-in console");
  await evaluate(axe.source);

  bucketName = `console-e2e-${Date.now()}`;
  const userName = `Console E2E ${Date.now()}`;
  await request("POST", "/buckets", { name: bucketName, object_lock: false });
  const user = await request("POST", "/users", { display_name: userName, role: "member" });
  userId = user.id;

  const routes = [
    { path: "/overview", heading: "Overview", title: "Overview" },
    { path: "/metrics", heading: "Metrics", title: "Metrics" },
    { path: "/buckets", heading: "Buckets", title: "Buckets" },
    { path: `/buckets/${bucketName}/browser`, heading: bucketName, title: bucketName },
    { path: `/buckets/${bucketName}/uploads`, heading: bucketName, title: bucketName },
    { path: `/buckets/${bucketName}/settings`, heading: bucketName, title: bucketName },
    { path: "/users", heading: "Users", title: "Users" },
    { path: `/users/${userId}`, heading: userName, title: "User" },
    { path: "/credentials", heading: "Temporary credentials", title: "Credentials" },
    { path: "/tags", heading: "Tags", title: "Tags" },
    { path: "/activity", heading: "Activity", title: "Activity" },
    { path: "/replication", heading: "Replication", title: "Replication" },
    { path: "/imports", heading: "Import", title: "Import" },
    { path: "/system/network", heading: "Network & Access", title: "Network & Access" },
    { path: "/system/authentication", heading: "Authentication", title: "Authentication" },
  ];

  for (const route of routes) await inspectRoute(route);

  viewportWidth = 390;
  await command("Emulation.setDeviceMetricsOverride", {
    width: 390,
    height: 844,
    deviceScaleFactor: 1,
    mobile: true,
  });
  for (const route of routes) await inspectRoute(route);

  const endpointStatus = await request("GET", "/system/endpoints");
  if (!endpointStatus.api_url || endpointStatus.issues.length) throw new Error("Expected valid local endpoints");
  await command("Browser.setDownloadBehavior", { behavior: "allow", downloadPath: profileDir });
  for (const [key, customName, filename, contentType, payload] of [
    ["active.html", null, "active.html", "text/html", '<script>window.shareExecuted=true;document.cookie="injected=1"</script>'],
    ["active.svg", null, "active.svg", "image/svg+xml", '<svg xmlns="http://www.w3.org/2000/svg" onload="window.shareExecuted=true"/>'],
    ["nested/résumé.pdf", null, "résumé.pdf", "application/pdf", "%PDF-1.4 filename test"],
    ["nested/original.txt", "renamed résumé.txt", "renamed résumé.txt", "text/plain", "custom filename bytes"],
    ["nested/100%2F+done.txt", " ", "100%2F+done.txt", "text/plain", "literal URL characters"],
  ]) {
    const signed = await request("POST", `/buckets/${bucketName}/objects/presign`, {
      key, method: "PUT", expires_in_secs: 300, content_type: contentType, origin: new URL(baseUrl).origin,
    });
    const status = await evaluate(`fetch(${JSON.stringify(signed.url)}, {
      method: "PUT", credentials: "omit", headers: { "Content-Type": ${JSON.stringify(contentType)} }, body: ${JSON.stringify(payload)}
    }).then(r => r.status)`);
    if (status !== 200) throw new Error(`Browser upload failed: ${status}`);
    const share = await request("POST", `/buckets/${bucketName}/objects/shares`, {
      key, delivery: "console_download", filename: customName, expires_in_secs: 300,
    });
    if (new URL(share.url).origin !== new URL(baseUrl).origin) throw new Error("Download link must target console");
    await command("Network.setBlockedURLs", { urls: [endpointStatus.api_url + "/*"] });
    const navigation = await command("Page.navigate", { url: share.url + "?response-content-type=text/html&response-content-disposition=inline" });
    if (!navigation.isDownload) throw new Error("Active object did not initiate a download");
    const deadline = Date.now() + 10_000;
    while (!(await readdir(profileDir)).includes(filename)) {
      if (Date.now() > deadline) throw new Error("Download did not complete");
      await new Promise(resolve => setTimeout(resolve, 50));
    }
    if ((await readFile(join(profileDir, filename), "utf8")) !== payload) throw new Error("Download bytes differ");
    if (await evaluate('!!window.shareExecuted || document.cookie.includes("injected=1")')) throw new Error("Shared content executed in console");
    const workerRefused = await evaluate(`navigator.serviceWorker.register(${JSON.stringify(share.url)}).then(() => false, () => true)`);
    if (!workerRefused) throw new Error("Shared object became a service worker");
    await command("Network.setBlockedURLs", { urls: [] });
    await request("DELETE", `/buckets/${bucketName}/objects/shares/${share.id}`);
  }
  process.stdout.write("Browser uploads and console downloads passed with API requests blocked during download\n");

  viewportWidth = 1440;
  await command("Emulation.setDeviceMetricsOverride", { width: 1440, height: 1000, deviceScaleFactor: 1, mobile: false });
  // Exercise the console's Blob download path, including the shared bulk helper and CORS exposure.
  const metadataFilename = "stored résumé.pdf";
  const metadataBytes = fixturePdf();
  const metadataPut = await request("POST", `/buckets/${bucketName}/objects/presign`, {
    key: "metadata.pdf", method: "PUT", expires_in_secs: 300,
  });
  const metadataResponse = await fetch(metadataPut.url, {
    method: "PUT", headers: { "Content-Disposition": "attachment; filename=\"fallback.pdf\"; filename*=UTF-8''stored%20r%C3%A9sum%C3%A9.pdf" },
    body: metadataBytes,
  });
  if (!metadataResponse.ok) throw new Error("Metadata upload failed");
  async function verifyMetadataDownload() {
    const deadline = Date.now() + 10_000;
    while (!(await readdir(profileDir)).includes(metadataFilename)) {
      if (Date.now() > deadline) throw new Error("Console ignored the stored Unicode filename");
      await new Promise(resolve => setTimeout(resolve, 50));
    }
    if ((await readFile(join(profileDir, metadataFilename), "utf8")) !== metadataBytes) throw new Error("Console changed stored object bytes");
    await rm(join(profileDir, metadataFilename));
  }
  const officePut = await request("POST", `/buckets/${bucketName}/objects/presign`, {
    key: "fixture.docx", method: "PUT", expires_in_secs: 300, origin: new URL(baseUrl).origin,
  });
  const officeStatus = await evaluate(`fetch(${JSON.stringify(officePut.url)}, {
    method: "PUT", credentials: "omit", body: Uint8Array.from(atob(${JSON.stringify(officeFixture)}), c => c.charCodeAt(0))
  }).then(r => r.status)`);
  if (officeStatus !== 200) throw new Error(`Office fixture upload failed: ${officeStatus}`);
  await inspectRoute({ path: `/buckets/${bucketName}/browser`, heading: bucketName, title: bucketName });
  await clickText("button", "fixture.docx");
  await waitFor(`document.querySelector('[role="dialog"] code')?.textContent === "Cairn Office preview"`, "Office text preview");
  await clickElement(`document.querySelector('[role="dialog"] button[aria-label="Close preview"]')`);
  await waitFor(`!!document.querySelector('button[aria-label="Actions for metadata.pdf"]')`, "metadata object");
  await clickText("button", "metadata.pdf");
  await waitFor(`!!document.querySelector('iframe[title="PDF preview: metadata.pdf"]')`, "PDF preview iframe");
  const pdfUrl = await evaluate(`document.querySelector('iframe[title="PDF preview: metadata.pdf"]').src`);
  const pdf = await fetch(pdfUrl, { headers: { Range: "bytes=0-4" } });
  if (pdf.status !== 206 || (await pdf.text()) !== "%PDF-"
    || pdf.headers.get("cross-origin-embedder-policy") !== "credentialless"
    || pdf.headers.get("content-security-policy") !== `frame-ancestors ${new URL(baseUrl).origin}`) {
    throw new Error("The signed PDF response did not opt into its console frame");
  }
  const frameDeadline = Date.now() + 8000;
  for (;;) {
    const { frameTree } = await command("Page.getFrameTree");
    if (frameTree.childFrames?.some(({ frame }) => frame.url === pdfUrl && !frame.unreachableUrl)) break;
    if (Date.now() > frameDeadline) throw new Error("The browser did not navigate to the PDF preview");
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  await clickElement(`document.querySelector('[role="dialog"] button[aria-label="Close preview"]')`);
  process.stdout.write("Office text preview and cross-origin PDF iframe passed\n");
  await clickElement(`document.querySelector('button[aria-label="Actions for metadata.pdf"]')`);
  await clickText('[role="menuitem"]', "Download");
  await verifyMetadataDownload();
  await clickElement(`[...document.querySelectorAll('[aria-label="Select metadata.pdf"]')].find(el => el.getBoundingClientRect().width > 0)`);
  await clickText("button", "Download");
  await verifyMetadataDownload();
  await clickElement(`[...document.querySelectorAll('[aria-label="Select metadata.pdf"]')].find(el => el.getBoundingClientRect().width > 0)`);
  process.stdout.write("Single and bulk console downloads honor stored Unicode filename metadata\n");

  // A copied URL must describe the currently selected delivery/method, not a previous result.
  await inspectRoute({ path: `/buckets/${bucketName}/browser`, heading: bucketName, title: bucketName });
  await waitFor(`!!document.querySelector('button[aria-label="Actions for active.html"]')`, "object actions");
  await clickElement(`document.querySelector('button[aria-label="Actions for active.html"]')`);
  await clickText('[role="menuitem"]', "Share");
  await clickText("button", "Create share link");
  await waitFor('!!document.querySelector("input[readonly]")?.value', "console share URL");
  const consoleLink = await evaluate('document.querySelector("input[readonly]").value');
  if (new URL(consoleLink).origin !== new URL(baseUrl).origin) throw new Error("Default share must download through console");
  await rm(join(profileDir, "active.html"));
  const defaultDownload = await command("Page.navigate", { url: consoleLink });
  if (!defaultDownload.isDownload) throw new Error("Blank filename did not download");
  const downloadDeadline = Date.now() + 10_000;
  while (!(await readdir(profileDir)).includes("active.html")) {
    if (Date.now() > downloadDeadline) throw new Error("Blank filename lost the object basename");
    await new Promise(resolve => setTimeout(resolve, 50));
  }
  if ((await readFile(join(profileDir, "active.html"), "utf8")) !== '<script>window.shareExecuted=true;document.cookie="injected=1"</script>') throw new Error("Blank-name share changed bytes");
  await selectLabeled("Delivery", "View in browser");
  await waitFor('!document.querySelector("input[readonly]")', "previous download link cleared");
  await clickText("button", "Create share link");
  await waitFor('!!document.querySelector("input[readonly]")?.value', "API share URL");
  const apiLink = await evaluate('document.querySelector("input[readonly]").value');
  if (new URL(apiLink).origin !== endpointStatus.api_url) throw new Error("Inline share must target API");
  await selectLabeled("Expires", "1 hour");
  await waitFor('!document.querySelector("input[readonly]")', "previous expiry link cleared");
  await clickText('[role="tab"]', "S3 link");
  await clickText("button", "Create presigned URL");
  await waitFor('!!document.querySelector("input[readonly]")?.value', "presigned GET URL");
  await selectLabeled("Type", "Upload (PUT)");
  await waitFor('!document.querySelector("input[readonly]")', "previous GET URL cleared");
  process.stdout.write("Share dialog clears URLs when delivery, expiry or S3 method changes\n");

  if (browserErrors.length) {
    throw new Error(`browser errors: ${browserErrors.join(" | ")}`);
  }
  process.stdout.write(`console e2e: ${routes.length} routes passed at desktop and mobile widths\n`);
} finally {
  if (userId) await request("DELETE", `/users/${userId}`).catch(() => {});
  if (bucketName) await request("DELETE", `/buckets/${bucketName}`).catch(() => {});
  socket.close();
  const exited = once(chrome, "exit");
  chrome.kill("SIGTERM");
  await Promise.race([
    exited,
    new Promise((resolve) => setTimeout(resolve, 5_000)),
  ]);
  await rm(profileDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
}
