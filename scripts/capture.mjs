// Capture README images from a running RelayQ API (no edits to the images).
//
//   RELAYQ_API=http://127.0.0.1:8080 JOB=1 node scripts/capture.mjs
//
// Needs Playwright with Chromium. Writes docs/media/ops-desktop.png,
// ops-phone.png, terminal.png and showcase.png (terminal and timeline
// side by side, composed from those two real captures).
import { createRequire } from "node:module";
import { readFileSync, writeFileSync, mkdirSync } from "node:fs";
import { fileURLToPath } from "node:url";
import path from "node:path";

const require = createRequire(import.meta.url);
const { chromium } = require("playwright");
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const media = path.join(root, "docs", "media");
const api = process.env.RELAYQ_API ?? "http://127.0.0.1:8080";
const job = process.env.JOB ?? "1";
mkdirSync(media, { recursive: true });

const esc = (s) => s.replace(/[&<>]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;" })[c]);
// Fail instead of saving a picture of a broken page: the error banner may only
// be visible when it carries a message.
async function assertNoEmptyBanner(page, name) {
  const b = await page.evaluate(() => {
    const el = document.getElementById("banner");
    return { shown: getComputedStyle(el).display !== "none", text: el.textContent.replace("Retry", "").trim() };
  });
  if (b.shown) throw new Error(`${name}: error banner visible (${b.text || "empty"})`);
}

const browser = await chromium.launch();
try {
  const desk = await browser.newPage({ viewport: { width: 1440, height: 1000 }, deviceScaleFactor: 2 });
  await desk.goto(`${api}/#job=${job}`);
  await desk.waitForSelector("#job-h");
  await desk.waitForSelector("#queues table");
  await assertNoEmptyBanner(desk, "desktop");
  await desk.screenshot({ path: path.join(media, "ops-desktop.png"), fullPage: true });

  const phone = await browser.newPage({ viewport: { width: 390, height: 844 }, deviceScaleFactor: 2, isMobile: true, hasTouch: true });
  await phone.goto(`${api}/#job=${job}`);
  await phone.waitForSelector("#job-h");
  await assertNoEmptyBanner(phone, "phone");
  await phone.screenshot({ path: path.join(media, "ops-phone.png"), fullPage: true });

  // The timeline panel alone, for the side-by-side image.
  const panel = await browser.newPage({ viewport: { width: 760, height: 900 }, deviceScaleFactor: 2 });
  await panel.goto(`${api}/#job=${job}`);
  await panel.waitForSelector("#job-h");
  const card = await panel.$("section.card");
  const timeline = await card.screenshot({ type: "png" });

  const transcript = readFileSync(path.join(media, "demo-terminal.txt"), "utf8");
  const term = await browser.newPage({ viewport: { width: 760, height: 600 }, deviceScaleFactor: 2 });
  await term.setContent(`<!doctype html><body style="margin:0;background:#111214">
<pre style="margin:0;padding:20px 22px;color:#e6e6e6;font:13px/1.5 ui-monospace,SFMono-Regular,Menlo,monospace;white-space:pre-wrap">${esc(transcript)}</pre></body>`);
  const termShot = await term.locator("pre").screenshot({ type: "png" });
  writeFileSync(path.join(media, "terminal.png"), termShot);

  const b64 = (b) => `data:image/png;base64,${b.toString("base64")}`;
  const combo = await browser.newPage({ viewport: { width: 1520, height: 900 }, deviceScaleFactor: 2 });
  await combo.setContent(`<!doctype html><body style="margin:0;background:#e9eaec;font:14px system-ui">
<div id="c" style="display:flex;gap:16px;align-items:flex-start;padding:16px;width:max-content">
 <figure style="margin:0;width:720px"><img src="${b64(termShot)}" style="width:720px;border-radius:8px;display:block"></figure>
 <figure style="margin:0;width:720px"><img src="${b64(timeline)}" style="width:720px;border-radius:8px;display:block;background:#fff"></figure>
</div></body>`);
  await combo.locator("#c").screenshot({ path: path.join(media, "showcase.png") });
  console.log("wrote ops-desktop.png ops-phone.png terminal.png showcase.png");
} finally {
  await browser.close();
}
