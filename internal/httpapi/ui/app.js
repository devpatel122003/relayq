"use strict";
// RelayQ operations page. Every number shown comes from /api/overview or
// /jobs/{id}/timeline; nothing here is hard-coded.

const $ = (id) => document.getElementById(id);
const STATUSES = ["ready", "scheduled", "running", "succeeded", "dead", "cancelled"];
let auto = true;
let timer = null;
let openJob = null;

function el(tag, attrs = {}, ...kids) {
  const n = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v === undefined || v === null || v === false) continue;
    if (k === "class") n.className = v;
    else if (k === "barWidth") n.style.width = v; // CSSOM, allowed by the CSP
    else if (k.startsWith("on")) n.addEventListener(k.slice(2), v);
    else n.setAttribute(k, v === true ? "" : v);
  }
  for (const k of kids.flat()) if (k !== null && k !== undefined) n.append(k.nodeType ? k : String(k));
  return n;
}

function fmtSecs(s) {
  if (s === undefined || s === null) return "n/a";
  if (s < 1) return `${(s * 1000).toFixed(0)} ms`;
  if (s < 120) return `${s.toFixed(1)} s`;
  if (s < 7200) return `${(s / 60).toFixed(1)} min`;
  return `${(s / 3600).toFixed(1)} h`;
}

function badge(status) {
  return el("span", { class: `badge s-${status}` }, status);
}

async function api(path, opts = {}) {
  const ctl = new AbortController();
  const t = setTimeout(() => ctl.abort(), 8000);
  try {
    const res = await fetch(path, { ...opts, signal: ctl.signal, headers: { Accept: "application/json", ...(opts.headers || {}) } });
    const body = await res.json().catch(() => ({}));
    if (!res.ok) {
      const err = new Error(body.error?.message || `HTTP ${res.status}`);
      err.status = res.status;
      err.code = body.error?.code;
      throw err;
    }
    return body;
  } catch (e) {
    if (e.name === "AbortError") throw new Error("Request timed out after 8 s");
    throw e;
  } finally {
    clearTimeout(t);
  }
}

function showBanner(msg) {
  $("banner-text").textContent = msg;
  $("banner").hidden = false;
}
function hideBanner() { $("banner").hidden = true; }

function table(caption, headers, rows, opts = {}) {
  const t = el("table", { class: opts.stack ? "stack" : "" },
    el("caption", {}, caption),
    el("thead", {}, el("tr", {}, headers.map((h) => el("th", { scope: "col", class: h.num ? "num" : "" }, h.label)))),
    el("tbody", {}, rows.map((r) => el("tr", {}, r.map((c, i) =>
      el("td", { "data-label": headers[i].label, class: headers[i].num ? "num" : "" }, c))))));
  return el("div", { class: "wrap" }, t);
}

function renderQueues(o) {
  const box = $("queues");
  box.replaceChildren();
  if (!o.queues.length) {
    box.append(el("p", { class: "muted" }, "No jobs yet. Submit one with ",
      el("code", {}, "relayq submit --queue demo --key order-1 --payload 7"), " or POST /jobs."));
    return;
  }
  const headers = [{ label: "Queue" }, ...STATUSES.map((s) => ({ label: s[0].toUpperCase() + s.slice(1), num: true })),
    { label: "Oldest due", num: true }, { label: "Wait p50 / p95 / p99", num: true }, { label: "Samples", num: true }];
  const rows = o.queues.map((q) => {
    const w = q.wait;
    const pct = (v) => (v === undefined ? "n/a" : fmtSecs(v));
    return [el("strong", {}, q.queue), ...STATUSES.map((s) => q.counts[s] ?? 0), fmtSecs(q.oldest_due_age_seconds),
      w.samples ? `${pct(w.p50_seconds)} / ${pct(w.p95_seconds)} / ${pct(w.p99_seconds)}` : "no samples", w.samples];
  });
  const win = o.queues[0]?.wait.window_seconds;
  box.append(table(`Job counts by status. Queue wait is claim time minus due time over the last ${fmtSecs(win)}; p95 needs 20 samples and p99 needs 100.`, headers, rows, { stack: true }));
}

function renderRetries(o) {
  const box = $("retries");
  box.replaceChildren();
  const qs = o.queues.filter((q) => Object.keys(q.retry_histogram).length);
  if (!qs.length) {
    box.append(el("p", { class: "muted" }, "No finished jobs yet."));
    return;
  }
  for (const q of qs) {
    const buckets = ["0", "1", "2", "3", "4", "5+"];
    const max = Math.max(1, ...buckets.map((b) => q.retry_histogram[b] || 0));
    box.append(el("h3", { class: "small" }, q.queue),
      el("ul", { class: "bars", "aria-label": `Retries per finished job in ${q.queue}` },
        buckets.map((b) => {
          const n = q.retry_histogram[b] || 0;
          return el("li", {}, el("span", {}, `${b} ${b === "1" ? "retry" : "retries"}`),
            el("span", { class: "bar", barWidth: `${(100 * n) / max}%`, "aria-hidden": "true" }),
            el("span", { class: "n" }, n));
        })));
  }
}

function renderWorkers(o) {
  const box = $("workers");
  box.replaceChildren();
  if (!o.workers.length) {
    box.append(el("p", { class: "muted" }, "No workers registered. Start one with ", el("code", {}, "relayq worker"), "."));
    return;
  }
  const headers = [{ label: "Worker" }, { label: "Queues" }, { label: "In flight", num: true }, { label: "Heartbeat age", num: true }, { label: "State" }];
  const rows = o.workers.map((w) => {
    const stale = w.heartbeat_age_seconds > 5;
    return [el("code", {}, w.id), w.queues.join(", "), `${w.in_flight} / ${w.concurrency}`, fmtSecs(w.heartbeat_age_seconds),
      stale ? el("span", { class: "badge s-stale" }, "no heartbeat") : w.stopping ? el("span", { class: "badge s-scheduled" }, "draining") : el("span", { class: "badge s-succeeded" }, "alive")];
  });
  box.append(table("Worker processes, newest heartbeat first. A worker row older than 5 s has stopped reporting.", headers, rows, { stack: true }));
}

function renderDead(o) {
  const box = $("dead");
  box.replaceChildren();
  if (!o.dead_letters.length) {
    box.append(el("p", { class: "muted" }, "No dead jobs."));
    return;
  }
  const headers = [{ label: "Job" }, { label: "Queue" }, { label: "Key" }, { label: "Attempts", num: true }, { label: "Last error" }];
  const rows = o.dead_letters.map((j) => [
    el("button", { type: "button", onclick: () => loadJob(j.id, true) }, `#${j.id}`), j.queue, el("code", {}, j.key),
    `${j.attempts} / ${j.max_attempts}`, j.last_error || ""]);
  box.append(table("Oldest 20 dead jobs. Open one to see its timeline and redrive it.", headers, rows, { stack: true }));
}

const LABELS = {
  claimed: ["Claimed", ""], receipt_written: ["Receipt written", "k-ok"], receipt_existed: ["Receipt already existed; insert skipped", "k-warn"],
  lease_expired: ["Lease expired; reaper took the job back", "k-bad"], stale_ack_rejected: ["Stale acknowledgement rejected by lease token", "k-warn"],
  succeeded: ["Succeeded", "k-ok"], retry_scheduled: ["Failed; retry scheduled", "k-warn"], dead: ["Dead", "k-bad"],
  cancel_requested: ["Cancel requested", "k-warn"], cancelled: ["Cancelled", ""], released: ["Released on worker shutdown", "k-warn"],
  redriven: ["Redriven", "k-warn"], scheduled_occurrence: ["Enqueued by schedule", ""], enqueued: ["Enqueued", ""],
};

function timelineItems(t) {
  const items = [{ at: t.job.created_at, kind: "enqueued", attempt: null, detail: null }];
  for (const a of t.attempts) items.push({ at: a.started_at, kind: "claimed", attempt: a.attempt, detail: { worker: a.worker_id } });
  for (const e of t.events) items.push({ at: e.at, kind: e.kind, attempt: e.attempt, detail: e.detail });
  items.sort((x, y) => new Date(x.at) - new Date(y.at));
  return items;
}

function describe(it) {
  const d = it.detail || {};
  switch (it.kind) {
    case "claimed": return d.worker ? `by ${d.worker}` : "";
    case "lease_expired": return d.next ? `next state: ${d.next}` : "";
    case "retry_scheduled": case "dead": return d.error ? `error: ${d.error}` : "";
    case "stale_ack_rejected": return d.op ? `${d.op} from an older attempt changed nothing` : "";
    case "redriven": return `by ${d.actor || "unknown"}: ${d.reason || ""}`;
    case "released": return d.reason || "";
    default: return d.migrated_from ? `migrated from ${d.migrated_from}` : "";
  }
}

function renderJob(t) {
  const j = t.job;
  const start = new Date(j.created_at);
  const facts = [["Queue", j.queue], ["Key", j.key], ["Attempts", `${j.attempts} of ${j.max_attempts} (total ${j.attempt_seq})`],
    ["Priority", j.priority], ["Due", new Date(j.run_at).toLocaleString()], ["Cancel requested", j.cancel_requested ? "yes" : "no"]];
  if (j.last_error) facts.push(["Last error", j.last_error]);
  if (j.progress) facts.push(["Progress", JSON.stringify(j.progress)]);
  const items = timelineItems(t);
  const actions = [];
  if (j.status === "dead") actions.push(el("button", { type: "button", class: "danger", onclick: () => openRedrive(j.id) }, "Redrive…"));
  if (["ready", "scheduled", "running"].includes(j.status)) actions.push(el("button", { type: "button", onclick: () => cancelJob(j.id) }, "Cancel job"));
  return el("article", { "aria-labelledby": "job-h" },
    el("div", { class: "jobhead" }, el("h3", { id: "job-h" }, `Job #${j.id}`), el("span", { class: "sr-only" }, "Status:"), badge(j.status)),
    el("dl", { class: "facts" }, facts.map(([k, v]) => el("div", {}, el("dt", {}, k), el("dd", {}, v)))),
    el("h3", { class: "small" }, "Attempt timeline"),
    el("ol", { class: "timeline" }, items.map((it) => {
      const [label, cls] = LABELS[it.kind] || [it.kind, ""];
      const dt = ((new Date(it.at) - start) / 1000).toFixed(3);
      return el("li", { class: cls },
        el("span", { class: "when" }, `+${dt}s`), " ",
        it.attempt ? el("span", { class: "tag" }, `attempt ${it.attempt}`) : null, it.attempt ? " " : null,
        el("strong", {}, label), " ", el("span", { class: "muted" }, describe(it)));
    })),
    el("h3", { class: "small" }, "Receipt"),
    t.receipt
      ? el("div", { class: "receipt" }, `One receipt for ${t.receipt.queue}/${t.receipt.key}, written by attempt ${t.receipt.attempt ?? "unknown"} at ${new Date(t.receipt.created_at).toLocaleTimeString()}.`)
      : el("div", { class: "receipt muted" }, "No receipt for this queue/key."),
    actions.length ? el("div", { class: "actions" }, actions) : null);
}

async function loadJob(id, focus) {
  const box = $("job");
  openJob = id;
  $("job-id").value = id;
  box.replaceChildren(el("p", { class: "muted" }, `Loading job #${id}…`));
  try {
    const t = await api(`/jobs/${encodeURIComponent(id)}/timeline`);
    box.replaceChildren(renderJob(t));
    if (focus) $("job-h").setAttribute("tabindex", "-1"), $("job-h").focus();
  } catch (e) {
    openJob = null;
    box.replaceChildren(el("p", { class: "error" }, e.status === 404 ? `No job with ID ${id}.` : `Could not load job #${id}: ${e.message}`),
      el("button", { type: "button", onclick: () => loadJob(id) }, "Try again"));
  }
}

async function cancelJob(id) {
  try {
    await api(`/jobs/${id}/cancel`, { method: "POST" });
  } catch (e) {
    showBanner(`Cancel failed: ${e.message}`);
  }
  loadJob(id);
}

function openRedrive(id) {
  $("redrive-id").textContent = `#${id}`;
  $("redrive-confirm").value = "";
  $("redrive-reason").value = "";
  $("redrive-error").textContent = "";
  $("redrive").dataset.id = id;
  $("redrive").showModal();
  $("redrive-confirm").focus();
}

async function submitRedrive(ev) {
  ev.preventDefault();
  const id = Number($("redrive").dataset.id);
  const confirmID = Number($("redrive-confirm").value.trim());
  const reason = $("redrive-reason").value.trim();
  if (confirmID !== id) { $("redrive-error").textContent = `Type ${id} to confirm.`; return; }
  if (!reason) { $("redrive-error").textContent = "Give a reason; it is saved in the audit trail."; return; }
  $("redrive-submit").disabled = true;
  try {
    await api(`/jobs/${id}/redrive`, { method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ confirm_id: confirmID, reason, actor: "ops-page" }) });
    $("redrive").close();
    loadJob(id, true);
    refresh();
  } catch (e) {
    $("redrive-error").textContent = e.message;
  } finally {
    $("redrive-submit").disabled = false;
  }
}

async function refresh() {
  try {
    const o = await api("/api/overview");
    hideBanner();
    $("meta").textContent = `Schema v${o.schema_version} · ${o.receipts} receipts · updated ${new Date(o.at).toLocaleTimeString()}`;
    renderQueues(o);
    renderRetries(o);
    renderWorkers(o);
    renderDead(o);
    if (openJob && !$("redrive").open) loadJob(openJob);
  } catch (e) {
    showBanner(`Could not load the overview: ${e.message}. Is the API running and the database reachable?`);
  }
  schedule();
}

function schedule() {
  clearTimeout(timer);
  if (auto) timer = setTimeout(refresh, 3000);
}

document.addEventListener("DOMContentLoaded", () => {
  $("auto").addEventListener("click", () => {
    auto = !auto;
    $("auto").setAttribute("aria-pressed", String(auto));
    $("auto").textContent = `Auto-refresh: ${auto ? "on" : "off"}`;
    schedule();
  });
  $("refresh").addEventListener("click", refresh);
  $("banner-retry").addEventListener("click", refresh);
  $("find").addEventListener("submit", (ev) => {
    ev.preventDefault();
    const v = $("job-id").value.trim();
    if (!/^[0-9]+$/.test(v)) {
      $("job").replaceChildren(el("p", { class: "error" }, "Enter a numeric job ID."));
      return;
    }
    history.replaceState(null, "", `#job=${v}`);
    loadJob(v, true);
  });
  $("redrive-form").addEventListener("submit", submitRedrive);
  $("redrive-cancel").addEventListener("click", () => $("redrive").close());
  const m = location.hash.match(/job=(\d+)/);
  if (m) loadJob(m[1]);
  refresh();
});
