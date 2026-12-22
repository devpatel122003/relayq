#!/usr/bin/env python3
"""Build benchmark tables and SVG charts from raw bench run folders.

Usage:
    python3 scripts/bench_report.py bench/runs/<run-folder> [...]

Reads meta.json, runs.jsonl and validation.json in each folder, refuses
folders that failed validation, writes docs/bench/*.svg and replaces the text
between the generated markers in BENCHMARKS.md and README.md. Numbers are
never typed by hand: rerun this script after a new benchmark.
Standard library only.
"""
import json
import pathlib
import statistics
import sys
from collections import defaultdict

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "docs" / "bench"
BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"  # validated categorical slots 1-3 (light surface)
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"


def load(folder):
    folder = pathlib.Path(folder).resolve()
    meta = json.loads((folder / "meta.json").read_text())
    runs = [json.loads(l) for l in (folder / "runs.jsonl").read_text().splitlines() if l.strip()]
    val = json.loads((folder / "validation.json").read_text())
    if not val.get("all_valid"):
        sys.exit(f"{folder}: validation failed, refusing to report: {val.get('invalid')}")
    return {"name": folder.name, "path": folder.relative_to(ROOT).as_posix(), "meta": meta, "runs": runs}


def kind(run):
    n = run["name"]
    if "-regress" in n:
        return "regress" + n.rsplit("-regress", 1)[1]
    for k in ("trickle-50", "smoke-1k", "prepare-ab", "pool-sweep-10k", "char-100k", "batch-ab-10k", "batch-ab-100k",
              "handler-5ms", "handler-50ms-low", "handler-50ms-high", "enqueue-notify-ab", "enqueue-notify-throttled", "enqueue-notify-more", "million"):
        if n.endswith(k):
            return k
    if "-million-fix-" in n:
        return "fix-" + n.rsplit("-million-fix-", 1)[1]
    if "-million-av-" in n:
        return "av-" + n.rsplit("-million-av-", 1)[1]
    for k in ("million-migration-0003", "million-sampled", "100k-sampled"):
        if n.endswith(k):
            return k
    if "-pgtune-commit-delay-" in n:
        return "pgtune" + n.rsplit("-pgtune", 1)[1]
    return "other"


def groups(runs, keys):
    g = defaultdict(list)
    for r in runs:
        g[tuple(r[k] for k in keys)].append(r)
    return dict(sorted(g.items()))


def stat(rs, field):
    vals = [r[field] for r in rs if r.get(field) is not None]
    if not vals:
        return None
    return {"median": statistics.median(vals), "min": min(vals), "max": max(vals), "n": len(vals)}


def fmt(s, digits=0):
    if s is None:
        return "n/a"
    f = f"{{:,.{digits}f}}"
    return f"{f.format(s['median'])} ({f.format(s['min'])}–{f.format(s['max'])})"


def hw(meta):
    h = meta["hardware"]
    return (f"{h['cpu']}, {h['logical_cpus']} logical CPUs, {h['memory']} RAM; {meta['go']}; "
            f"{meta['postgres'].split(' on ')[0]} on the same machine")


def provenance(run):
    m = run["meta"]
    dirty = f" (dirty: {m['dirty_files']})" if m.get("dirty_files") else (" (dirty tree, see [note](#note-on-dirty-tree))" if m["dirty"] else "")
    return (f"Revision `{m['revision'][:12]}`{dirty}, schema v{m['schema_version']}, seed {m['seed']}, "
            f"{m['repeats']} repeats in alternating order after a {m['warmup_jobs']}-job warmup. "
            f"Raw data: [`{run['path']}`]({run['path']}/runs.jsonl).")


# ---------- SVG ----------

def nice_max(v):
    """Smallest 1, 2, 2.5, 4, 5, 6 or 8 times a power of ten that is >= v."""
    for mag in range(-3, 12):
        for step in (1, 2, 2.5, 4, 5, 6, 8):
            top = step * 10 ** mag
            if top >= v:
                return top
    return v


def line_chart(path, title, subtitle, series, xlabel, ylabel, xs, log_x=True):
    """series: list of (label, color, [(x, median, min, max)])."""
    W, H, L, R, T, B = 720, 400, 70, 130, 84, 56
    pw, ph = W - L - R, H - T - B
    ymax = nice_max(max(p[3] for _, _, pts in series for p in pts) * 1.05)
    import math
    def X(x):
        if log_x:
            lo, hi = math.log(xs[0]), math.log(xs[-1])
            return L + (math.log(x) - lo) / (hi - lo) * pw
        return L + (x - xs[0]) / (xs[-1] - xs[0]) * pw
    def Y(y):
        return T + ph - y / ymax * ph
    o = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" '
         f'aria-labelledby="t d" font-family="system-ui, -apple-system, Segoe UI, sans-serif">',
         f'<title id="t">{title}</title><desc id="d">{subtitle}</desc>',
         f'<rect width="{W}" height="{H}" fill="#ffffff"/>',
         f'<text x="{L}" y="26" font-size="16" font-weight="600" fill="{INK}">{title}</text>',
         f'<text x="{L}" y="46" font-size="12" fill="{INK2}">{subtitle}</text>']
    for i in range(6):
        v = ymax * i / 5
        y = Y(v)
        o.append(f'<line x1="{L}" x2="{L+pw}" y1="{y:.1f}" y2="{y:.1f}" stroke="{GRID}"/>')
        o.append(f'<text x="{L-8}" y="{y+4:.1f}" font-size="11" fill="{INK2}" text-anchor="end">{v:,.0f}</text>')
    for x in xs:
        o.append(f'<text x="{X(x):.1f}" y="{T+ph+18}" font-size="11" fill="{INK2}" text-anchor="middle">{x}</text>')
    o.append(f'<line x1="{L}" x2="{L+pw}" y1="{T+ph}" y2="{T+ph}" stroke="{INK2}"/>')
    o.append(f'<text x="{L+pw/2}" y="{H-12}" font-size="12" fill="{INK2}" text-anchor="middle">{xlabel}</text>')
    o.append(f'<text transform="translate(16 {T+ph/2}) rotate(-90)" font-size="12" fill="{INK2}" text-anchor="middle">{ylabel}</text>')
    for label, color, pts in series:
        d = " ".join(f"{'M' if i == 0 else 'L'}{X(p[0]):.1f},{Y(p[1]):.1f}" for i, p in enumerate(pts))
        o.append(f'<path d="{d}" fill="none" stroke="{color}" stroke-width="2"/>')
        for x, med, lo, hi in pts:
            o.append(f'<line x1="{X(x):.1f}" x2="{X(x):.1f}" y1="{Y(lo):.1f}" y2="{Y(hi):.1f}" stroke="{color}" stroke-width="1.5"/>')
            o.append(f'<circle cx="{X(x):.1f}" cy="{Y(med):.1f}" r="4" fill="{color}" stroke="#ffffff" stroke-width="2"/>')
    # Direct labels at line ends, pushed apart so they never overlap.
    ends = sorted(((Y(pts[-1][1]) + 4, X(pts[-1][0]) + 10, label) for label, _, pts in series), reverse=True)
    last = None
    for y, x, label in ends:
        if last is not None and last - y < 15:
            y = last - 15
        last = y
        o.append(f'<text x="{x:.1f}" y="{y:.1f}" font-size="12" fill="{INK}">{label}</text>')
    # legend (identity never by color alone: labels at line ends + legend)
    ly, lx = 68, L
    for label, color, _ in (series if len(series) > 1 else []):
        o.append(f'<rect x="{lx:.0f}" y="{ly-5}" width="12" height="3" fill="{color}"/>')
        o.append(f'<text x="{lx+16:.0f}" y="{ly}" font-size="11" fill="{INK2}">{label}</text>')
        lx += 16 + 7 * len(label) + 18
    o.append(f'<text x="{L}" y="{H-12}" font-size="10" fill="{INK2}">dot = median, whisker = min–max</text>')
    o.append("</svg>")
    path.write_text("\n".join(o) + "\n")


def bar_chart(path, title, subtitle, bars, ylabel, digits=0):
    """bars: list of (group, label, color, median, min, max)."""
    W, H, L, R, T, B = 720, 360, 70, 30, 64, 70
    pw, ph = W - L - R, H - T - B
    ymax = nice_max(max(b[5] for b in bars) * 1.05)
    def Y(y):
        return T + ph - y / ymax * ph
    o = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" '
         f'aria-labelledby="t d" font-family="system-ui, -apple-system, Segoe UI, sans-serif">',
         f'<title id="t">{title}</title><desc id="d">{subtitle}</desc>',
         f'<rect width="{W}" height="{H}" fill="#ffffff"/>',
         f'<text x="{L}" y="26" font-size="16" font-weight="600" fill="{INK}">{title}</text>',
         f'<text x="{L}" y="46" font-size="12" fill="{INK2}">{subtitle}</text>']
    for i in range(6):
        v = ymax * i / 5
        o.append(f'<line x1="{L}" x2="{L+pw}" y1="{Y(v):.1f}" y2="{Y(v):.1f}" stroke="{GRID}"/>')
        o.append(f'<text x="{L-8}" y="{Y(v)+4:.1f}" font-size="11" fill="{INK2}" text-anchor="end">{v:,.0f}</text>')
    gnames = list(dict.fromkeys(b[0] for b in bars))
    slot = pw / len(gnames)
    bw = min(56, slot / 3)
    for gi, g in enumerate(gnames):
        members = [b for b in bars if b[0] == g]
        x0 = L + gi * slot + slot / 2 - (len(members) * (bw + 2)) / 2
        for mi, (_, label, color, med, lo, hi) in enumerate(members):
            x = x0 + mi * (bw + 2)
            y = Y(med)
            o.append(f'<path d="M{x:.1f},{T+ph} V{y+4:.1f} q0,-4 4,-4 h{bw-8:.1f} q4,0 4,4 V{T+ph} Z" fill="{color}"/>')
            cx = x + bw / 2
            o.append(f'<line x1="{cx:.1f}" x2="{cx:.1f}" y1="{Y(lo):.1f}" y2="{Y(hi):.1f}" stroke="{INK}" stroke-width="1.5"/>')
            o.append(f'<text x="{cx:.1f}" y="{Y(hi)-6:.1f}" font-size="11" fill="{INK}" text-anchor="middle">{med:,.{digits}f}</text>')
            o.append(f'<text x="{cx:.1f}" y="{T+ph+16}" font-size="11" fill="{INK2}" text-anchor="middle">{label}</text>')
        o.append(f'<text x="{L+gi*slot+slot/2:.1f}" y="{T+ph+36}" font-size="12" fill="{INK}" text-anchor="middle">{g}</text>')
    o.append(f'<line x1="{L}" x2="{L+pw}" y1="{T+ph}" y2="{T+ph}" stroke="{INK2}"/>')
    o.append(f'<text transform="translate(16 {T+ph/2}) rotate(-90)" font-size="12" fill="{INK2}" text-anchor="middle">{ylabel}</text>')
    o.append(f'<text x="{L}" y="{H-10}" font-size="10" fill="{INK2}">bar = median, whisker = min–max</text>')
    o.append("</svg>")
    path.write_text("\n".join(o) + "\n")


# ---------- sections ----------

def section_smoke(run):
    rs = run["runs"]
    jobs = rs[0]["jobs"]
    out = [f"### {jobs:,} jobs: 1 to 32 workers, pool of 12 connections", "", provenance(run), "",
           "| Workers | Drain rate, jobs/s (phased) | End-to-end rate, jobs/s (concurrent) | Enqueue rate, jobs/s (concurrent) "
           "| Queue wait p50 / p95 ms (concurrent) | Pool waits (concurrent) | Machine CPU busy % (concurrent) |",
           "| ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    ph = groups([r for r in rs if r["mode"] == "phased"], ["workers"])
    co = groups([r for r in rs if r["mode"] == "concurrent"], ["workers"])
    for (w,), prs in ph.items():
        crs = co.get((w,), [])
        p95 = stat(crs, "wait_p95_ms")
        out.append(f"| {w} | {fmt(stat(prs,'drain_rate'))} | {fmt(stat(crs,'e2e_rate'))} | {fmt(stat(crs,'enqueue_rate'))} "
                   f"| {fmt(stat(crs,'wait_p50_ms'),1)} / {fmt(p95,1)} | {fmt(stat(crs,'pool_wait_count'))} | {fmt(stat(crs,'machine_busy_pct'))} |")
    out.append("")
    out.append("Cells show median (min–max) over the repeats. Every run reconciled all accepted IDs to `succeeded` with one receipt each, zero lease expiries and zero retries.")
    return out, ph, co


def section_char(run):
    rs = run["runs"]
    g = groups(rs, ["workers"])
    jobs = rs[0]["jobs"]
    out = [f"### {jobs:,} jobs: characterization, phased mode, pool of 12", "", provenance(run), "",
           "| Workers | Enqueue rate, jobs/s | Drain rate, jobs/s | Drain time, s | Backlog wait p50 / p99 s | Pool waits | Machine CPU busy % | Lease expiries | Retries |",
           "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for (w,), rr in g.items():
        p50 = stat(rr, "wait_p50_ms"); p99 = stat(rr, "wait_p99_ms")
        s50 = {k: (v / 1000 if k != "n" else v) for k, v in p50.items()} if p50 else None
        s99 = {k: (v / 1000 if k != "n" else v) for k, v in p99.items()} if p99 else None
        out.append(f"| {w} | {fmt(stat(rr,'enqueue_rate'))} | {fmt(stat(rr,'drain_rate'))} | {fmt(stat(rr,'drain_s'),1)} "
                   f"| {fmt(s50,1)} / {fmt(s99,1)} | {fmt(stat(rr,'pool_wait_count'))} | {fmt(stat(rr,'machine_busy_pct'))} "
                   f"| {sum(r['lease_expired'] for r in rr)} | {sum(r['retries'] for r in rr)} |")
    out += ["", "In phased mode every job is enqueued before workers start, so \"backlog wait\" is mostly position in a 100,000-job queue, not scheduling delay."]
    return out, g


def section_pool(run):
    rs = run["runs"]
    g = groups(rs, ["pool"])
    out = [f"### {rs[0]['jobs']:,} jobs: {rs[0]['workers']} workers, pool size varied", "", provenance(run), "",
           "| Pool size | Drain rate, jobs/s | Pool waits | Pool wait total, ms | Machine CPU busy % |", "| ---: | ---: | ---: | ---: | ---: |"]
    for (p,), rr in g.items():
        out.append(f"| {p} | {fmt(stat(rr,'drain_rate'))} | {fmt(stat(rr,'pool_wait_count'))} | {fmt(stat(rr,'pool_wait_ms'))} | {fmt(stat(rr,'machine_busy_pct'))} |")
    return out, g


def section_ab(run):
    rs = run["runs"]
    g = groups(rs, ["workers", "prepared"])
    out = [f"### Prepared vs unprepared hot-path statements, {rs[0]['jobs']:,} jobs", "", provenance(run), "",
           "| Workers | Unprepared drain, jobs/s | Prepared drain, jobs/s | Ratio of medians |", "| ---: | ---: | ---: | ---: |"]
    for w in sorted({k[0] for k in g}):
        a, b = stat(g[(w, False)], "drain_rate"), stat(g[(w, True)], "drain_rate")
        out.append(f"| {w} | {fmt(a)} | {fmt(b)} | {b['median']/a['median']:.2f}x |")
    return out, g


BATCH_LABEL = {"none": "no batching", "complete": "completions batched", "all": "claims and completions batched"}


def per_job(rs, field):
    return stat([{"v": r[field] / r["jobs"]} for r in rs if r.get(field) is not None], "v")


def section_batch(run):
    rs = run["runs"]
    g = groups(rs, ["workers", "batch"])
    modes = [m for m in ("none", "complete", "all") if any(k[1] == m for k in g)]
    ws = sorted({k[0] for k in g})
    out = [f"### Batched claims and completions, {rs[0]['jobs']:,} jobs, pool of {rs[0]['pool']}", "", provenance(run), "",
           "| Workers | " + " | ".join(f"{BATCH_LABEL[m]}, jobs/s" for m in modes) + " | All vs none | Claim + complete statements per job (none → all) |",
           "| ---: | " + " | ".join("---:" for _ in modes) + " | ---: | ---: |"]
    for w in ws:
        cells = [fmt(stat(g[(w, m)], "drain_rate")) for m in modes]
        a, b = stat(g[(w, "none")], "drain_rate"), stat(g[(w, "all")], "drain_rate")
        sa = stat([{"v": (r["claim_statements"] + r["complete_statements"]) / r["jobs"]} for r in g[(w, "none")]], "v")
        sb = stat([{"v": (r["claim_statements"] + r["complete_statements"]) / r["jobs"]} for r in g[(w, "all")]], "v")
        out.append(f"| {w} | " + " | ".join(cells) + f" | {b['median']/a['median']:.2f}x | {sa['median']:.2f} → {sb['median']:.2f} |")
    out += ["", "The demo handler also writes one receipt per job in its own transaction, so total commits per job are "
            "the last column plus one. Claim statements include empty polls near the end of a run. "
            f"Batches in flight at once: {rs[0].get('batch_writers', 'n/a')}."]
    return out, g, modes, ws


def section_handler(ms, folders):
    rs = [r for f in folders for r in f["runs"]]
    g = groups(rs, ["workers", "batch"])
    ws = sorted({k[0] for k in g})
    jobs = sorted({r["jobs"] for r in rs})
    out = [f"### Handlers that take {ms} ms per job, pool of {rs[0]['pool']}", ""]
    for f in folders:
        wf = sorted({r["workers"] for r in f["runs"]})
        out += [f"Workers {', '.join(map(str, wf))}, {f['runs'][0]['jobs']:,} jobs per run. " + provenance(f), ""]
    out += [f"Ceiling = workers × 1000 / {ms}: the rate if every worker spent all its time inside the handler and none on the queue.", "",
            "| Workers | Ceiling, jobs/s | No batching, jobs/s | Batched, jobs/s | Share of ceiling (none / batched) | Pool waits per job (none / batched) | Statements per job (none → batched) |",
            "| ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for w in ws:
        ceil = w * 1000 / ms
        a, b = stat(g[(w, "none")], "drain_rate"), stat(g[(w, "all")], "drain_rate")
        pa = statistics.median(r["pool_wait_count"] / r["jobs"] for r in g[(w, "none")])
        pb = statistics.median(r["pool_wait_count"] / r["jobs"] for r in g[(w, "all")])
        sa = statistics.median((r["claim_statements"] + r["complete_statements"]) / r["jobs"] for r in g[(w, "none")])
        sb = statistics.median((r["claim_statements"] + r["complete_statements"]) / r["jobs"] for r in g[(w, "all")])
        out.append(f"| {w} | {ceil:,.0f} | {fmt(a)} | {fmt(b)} | {100*a['median']/ceil:.0f}% / {100*b['median']/ceil:.0f}% "
                   f"| {pa:.2f} / {pb:.2f} | {sa:.2f} → {sb:.2f} |")
    return out, g, ws, jobs


def section_trickle(run):
    rs = run["runs"]
    g = groups(rs, ["workers", "poll_ms", "notify"])
    r0 = rs[0]
    out = [f"### Waking idle workers: one job at a time, {r0['rate']} jobs/s, pool of {r0['pool']}", "",
           f"{r0['jobs']:,} jobs per run, enqueued one by one at a steady {r0['rate']} jobs/s (trickle mode), so workers are idle most of the time. "
           + provenance(run), "",
           "Queue wait = claim time minus enqueue time, by database clock. Claim statements per job include the empty polls an idle worker sends.", "",
           "| Workers | Poll interval | LISTEN wake-ups | Queue wait p50, ms | Queue wait p95, ms | Claim statements per job |",
           "| ---: | ---: | --- | ---: | ---: | ---: |"]
    for (w, poll, nt), v in g.items():
        cs = statistics.median(r["claim_statements"] / r["jobs"] for r in v)
        out.append(f"| {w} | {poll:,.0f} ms | {'on' if nt else 'off'} | {fmt(stat(v, 'wait_p50_ms'), 1)} | {fmt(stat(v, 'wait_p95_ms'), 1)} | {cs:.2f} |")
    return out, g


def section_regress(folders):
    """Same benchmark, old and new revision, run in turn (A, B, A, B)."""
    revs = list(dict.fromkeys(f["meta"]["revision"][:12] for f in folders))
    rs = [dict(r, rev=f["meta"]["revision"][:12]) for f in folders for r in f["runs"]]
    g = groups(rs, ["workers", "rev"])
    ws = sorted({k[0] for k in g})
    old, new = revs[0], revs[1]
    out = ["### Regression check: claim changes against the previous revision", "",
           f"Phased drain of {rs[0]['jobs']:,} jobs, pool of {rs[0]['pool']}. `{old}` (before) and `{new}` (after the lost-reply and "
           f"LISTEN changes) were run in turn, one revision after the other, {len(folders)} folders in all. Raw data: "
           + ", ".join(f"[{i + 1}]({f['path']}/runs.jsonl)" for i, f in enumerate(folders)) + ".", "",
           f"| Workers | Runs per revision | `{old}`, jobs/s | `{new}`, jobs/s | Change |", "| ---: | ---: | ---: | ---: | ---: |"]
    for w in ws:
        a, b = stat(g[(w, old)], "drain_rate"), stat(g[(w, new)], "drain_rate")
        out.append(f"| {w} | {a['n']} | {fmt(a)} | {fmt(b)} | {b['median']/a['median']:.2f}x |")
    return out


def section_enqueue(folders):
    """Single-row enqueues with NOTIFY on and off, per revision."""
    r0 = folders[0]["runs"][0]
    out = ["### Cost of wake-up notifications on single-row enqueue", "",
           f"Concurrent mode: {r0['producers']} producers each insert one job per statement while {r0['workers']} workers drain "
           f"({r0['jobs']:,} jobs per run, pool {r0['pool']}). Notifications on and off alternate within each folder. "
           "Enqueue rate = jobs accepted per second of enqueue time; end-to-end = jobs finished per second from the first enqueue. Raw data: "
           + ", ".join(f"[{f['meta']['revision'][:12]}]({f['path']}/runs.jsonl)" for f in folders) + ".", "",
           "| Revision | Notifications | Runs | Enqueue, jobs/s | End-to-end, jobs/s |", "| --- | --- | ---: | ---: | ---: |"]
    res = {}
    for f in folders:
        g = groups(f["runs"], ["notify"])
        rev = f["meta"]["revision"][:12]
        thr = not f["name"].endswith("notify-ab")
        label = "throttled (one per queue per 5 ms)" if thr else "one per enqueue"
        for nt in (False, True):
            e, x = stat(g[(nt,)], "enqueue_rate"), stat(g[(nt,)], "e2e_rate")
            res[(thr, nt)] = (e, x)
            out.append(f"| `{rev}` | {label if nt else 'off'} | {e['n']} | {fmt(e)} | {fmt(x)} |")
    return out, res


def section_commit_delay(folders):
    """commit_delay 0 vs 1000 us, run in turn (A, B, A, B)."""
    rs = [dict(r, cd=int(f["name"].split("-commit-delay-")[1].split("-")[0])) for f in folders for r in f["runs"]]
    g = groups(rs, ["workers", "batch", "cd"])
    out = [f"### `commit_delay` 0 against 1000 µs, {rs[0]['jobs']:,} jobs", "",
           "`commit_delay` makes a committing transaction wait up to that many microseconds so that other commits can share "
           "one transaction-log flush (it only applies when at least `commit_siblings`, default 5, other transactions are open). "
           f"Phased drain of {rs[0]['jobs']:,} jobs, pool {rs[0]['pool']}; the setting was changed on the database between folders, run in turn "
           f"(0, 1000, 0, 1000), {len(folders)} folders. Raw data: "
           + ", ".join(f"[{i + 1}]({f['path']}/runs.jsonl)" for i, f in enumerate(folders)) + ".", "",
           "| Workers | Batching | Runs per setting | `commit_delay` 0, jobs/s | `commit_delay` 1000, jobs/s | Change |",
           "| ---: | --- | ---: | ---: | ---: | ---: |"]
    for w in sorted({k[0] for k in g}):
        for b in ("none", "all"):
            a, c = stat(g[(w, b, 0)], "drain_rate"), stat(g[(w, b, 1000)], "drain_rate")
            out.append(f"| {w} | {'batched' if b == 'all' else 'none'} | {a['n']} | {fmt(a)} | {fmt(c)} | {c['median']/a['median']:.2f}x |")
    return out


def section_million(run, ref=None):
    """ref: commit_delay=0 folders from the same session, 10,000 jobs, same settings."""
    rs = run["runs"]
    g = groups(rs, ["workers"])
    r0 = rs[0]
    out = [f"### One million jobs, pool of {r0['pool']}", "",
           f"Phased mode: {r0['jobs']:,} jobs enqueued in batches, then drained. Pool {r0['pool']}, batching on. " + provenance(run), "",
           "Every run was validated: each job succeeded exactly once with one receipt, with no lease expiries or retries. "
           "The last column is the batched 10,000-job drain rate from the `commit_delay` 0 folders above, measured minutes earlier "
           "in the same session with the same settings, so the two can be compared.", "",
           "| Workers | Runs | Enqueue, jobs/s | Drain, jobs/s | Drain time, s | 10,000 jobs, same session, jobs/s |",
           "| ---: | ---: | ---: | ---: | ---: | ---: |"]
    refg = groups([r for f in (ref or []) for r in f["runs"] if r["batch"] == "all"], ["workers"])
    for (w,), v in g.items():
        d = stat(v, "drain_rate")
        secs = statistics.median(r0["jobs"] / r["drain_rate"] for r in v)
        rr = stat(refg.get((w,), []), "drain_rate")
        cmp = f"{fmt(rr)} ({d['median']/rr['median']:.2f}x)" if rr else "not run"
        out.append(f"| {w} | {d['n']} | {fmt(stat(v, 'enqueue_rate'))} | {fmt(d)} | {secs:,.0f} | {cmp} |")
    return out


def section_autovacuum(ab, mig, sampled, fix=()):
    """ab: alternating default/tuned folders; mig: run with migration 0003 and naptime 10s."""
    def dead(f):
        p = ROOT / f["path"] / "stats.txt"
        if not p.exists():
            return None
        d = [int(x.split("|")[6]) for x in p.read_text().splitlines() if x.count("|") >= 10]
        return max(d) if d else None
    out = ["### Autovacuum settings, 1,000,000 jobs, 32 workers", "",
           "Phased drain, pool 12, batching on. `stats.txt` in each folder samples the `jobs` table's statistics every 5 s "
           "(updates, dead rows, autovacuum count). Default = PostgreSQL defaults (`autovacuum_naptime` 1 min, "
           "`autovacuum_vacuum_scale_factor` 0.2). Tuned = naptime 10 s and scale factor 0.02, set server-wide; the four runs alternated.", "",
           "| Run | Settings | Revision | Drain, jobs/s | Peak dead rows | Data |", "| --- | --- | --- | ---: | ---: | --- |"]
    for f in ab + mig:
        r = f["runs"]
        name = f["name"].rsplit("-million-", 1)[1]
        sett = ("naptime 10 s, scale factor 0.02 (server)" if "tuned" in name else
                "naptime 10 s (server), scale factor 0.02 on `jobs` (migration 0003)" if "migration" in name else "defaults")
        pk = dead(f)
        for x in r:
            out.append(f"| {name} | {sett} | `{f['meta']['revision'][:12]}` | {x['drain_rate']:,.0f} | {pk:,} | [raw]({f['path']}/runs.jsonl) |" if pk else
                       f"| {name} | {sett} | `{f['meta']['revision'][:12]}` | {x['drain_rate']:,.0f} | n/a | [raw]({f['path']}/runs.jsonl) |")
    if fix:
        g = defaultdict(list)
        for f in fix:
            g["after" if "after" in f["name"] else "before"] += [(x["drain_rate"], dead(f), f) for x in f["runs"]]
        out += ["", "**The shipped change, before and after**, run in turn (after, before, after, before). Before = the previous revision "
                f"`{g['before'][0][2]['meta']['revision'][:12]}` on server defaults; after = `{g['after'][0][2]['meta']['revision'][:12]}` "
                "(migration 0003) with `autovacuum_naptime` 10 s on the server.", "",
                "| Version | Runs | Drain, jobs/s | Peak dead rows | Data |", "| --- | ---: | ---: | ---: | --- |"]
        for k in ("before", "after"):
            rates = [x[0] for x in g[k]]
            out.append(f"| {k} | {len(rates)} | {statistics.median(rates):,.0f} ({min(rates):,.0f}–{max(rates):,.0f}) | "
                       f"{max(x[1] for x in g[k]):,} | " + ", ".join(f"[{i + 1}]({x[2]['path']}/runs.jsonl)" for i, x in enumerate(g[k])) + " |")
        a_, b_ = statistics.median(x[0] for x in g["after"]), statistics.median(x[0] for x in g["before"])
        out.append(f"\nChange in median drain rate: {a_/b_:.2f}x.")
    if sampled:
        out += ["", "Drain rate against dead rows during the default-settings run "
                f"[`{sampled['name']}`]({sampled['path']}/stats.txt), 5-second samples (two updates per job):", "",
                "| Dead rows | Samples | Median jobs/s |", "| --- | ---: | ---: |"]
        p = (ROOT / sampled["path"] / "stats.txt").read_text().splitlines()
        v = [tuple(map(float, (x.split("|")[0], x.split("|")[3], x.split("|")[6]))) for x in p if x.count("|") >= 10]
        rates = [((b[1] - a[1]) / 2 / (b[0] - a[0]), b[2]) for a, b in zip(v, v[1:]) if b[1] > a[1]][1:-1]
        buckets = defaultdict(list)
        for r_, d in rates:
            buckets[min(int(d // 100000), 3)].append(r_)
        for k in sorted(buckets):
            label = f"{k*100:,}k to {(k+1)*100:,}k" if k < 3 else "300k and more"
            out.append(f"| {label} | {len(buckets[k])} | {statistics.median(buckets[k]):,.0f} |")
    return out


def replace_block(path, name, body):
    text = path.read_text()
    begin, end = f"<!-- {name}:begin -->", f"<!-- {name}:end -->"
    if begin not in text:
        sys.exit(f"{path}: missing {begin}")
    head, rest = text.split(begin, 1)
    _, tail = rest.split(end, 1)
    path.write_text(head + begin + "\n" + body.rstrip() + "\n" + end + tail)


def main(folders):
    runs = {kind(r): r for r in map(load, folders)}
    OUT.mkdir(parents=True, exist_ok=True)
    md = ["_Generated by `scripts/bench_report.py` from the raw files linked in each section. Do not edit by hand._", ""]
    any_run = next(iter(runs.values()))
    md += [f"Hardware: {hw(any_run['meta'])}.", ""]
    headline = []
    charts = []
    if "smoke-1k" in runs:
        s, ph, co = section_smoke(runs["smoke-1k"])
        md += s + ["", "![Throughput vs workers, 1,000 jobs](docs/bench/throughput-1k.svg)", ""]
        xs = [k[0] for k in ph]
        line_chart(OUT / "throughput-1k.svg", "Throughput vs worker count (1,000 jobs, pool 12)",
                   f"{runs['smoke-1k']['meta']['repeats']} repeats per point on {runs['smoke-1k']['meta']['hardware']['logical_cpus']} CPUs; PostgreSQL on the same machine",
                   [("drain (phased)", BLUE, [(k[0],) + tuple(stat(v, 'drain_rate')[f] for f in ('median', 'min', 'max')) for k, v in ph.items()]),
                    ("end-to-end", ORANGE, [(k[0],) + tuple(stat(v, 'e2e_rate')[f] for f in ('median', 'min', 'max')) for k, v in co.items()])],
                   "workers (log scale)", "jobs per second", xs)
        md += ["![Queue wait vs workers, 1,000 jobs, concurrent mode](docs/bench/queue-wait-1k.svg)", ""]
        line_chart(OUT / "queue-wait-1k.svg", "Queue wait vs worker count (1,000 jobs, concurrent mode)",
                   "claim time minus due time; enqueue outpaces drain, so this includes backlog",
                   [("p50", BLUE, [(k[0],) + tuple(stat(v, 'wait_p50_ms')[f] for f in ('median', 'min', 'max')) for k, v in co.items()]),
                    ("p95", ORANGE, [(k[0],) + tuple(stat(v, 'wait_p95_ms')[f] for f in ('median', 'min', 'max')) for k, v in co.items()])],
                   "workers (log scale)", "milliseconds", xs)

    if "char-100k" in runs:
        s, g = section_char(runs["char-100k"])
        md += s + ["", "![Drain rate vs workers, 100,000 jobs](docs/bench/throughput-100k.svg)", ""]
        xs = [k[0] for k in g]
        line_chart(OUT / "throughput-100k.svg", "Drain rate vs worker count (100,000 jobs, pool 12)",
                   f"{runs['char-100k']['meta']['repeats']} repeats per point; phased mode (all jobs enqueued first)",
                   [("drain (phased)", BLUE, [(k[0],) + tuple(stat(v, 'drain_rate')[f] for f in ('median', 'min', 'max')) for k, v in g.items()])],
                   "workers (log scale)", "jobs per second", xs)

    if "pool-sweep-10k" in runs:
        s, g = section_pool(runs["pool-sweep-10k"])
        md += s + ["", "![Drain rate vs pool size](docs/bench/pool-sweep.svg)", ""]
        xs = [k[0] for k in g]
        line_chart(OUT / "pool-sweep.svg", f"Drain rate vs connection pool size ({runs['pool-sweep-10k']['runs'][0]['workers']} workers)",
                   f"{runs['pool-sweep-10k']['runs'][0]['jobs']:,} jobs, {runs['pool-sweep-10k']['meta']['repeats']} repeats per point",
                   [("drain (phased)", BLUE, [(k[0],) + tuple(stat(v, 'drain_rate')[f] for f in ('median', 'min', 'max')) for k, v in g.items()])],
                   "pool size (log scale)", "jobs per second", xs)
    if "prepare-ab" in runs:
        s, g = section_ab(runs["prepare-ab"])
        md += s + ["", "![Prepared vs unprepared statements](docs/bench/prepare-ab.svg)", ""]
        bars = []
        for w in sorted({k[0] for k in g}):
            for prep, label, color in ((False, "unprepared", ORANGE), (True, "prepared", BLUE)):
                st = stat(g[(w, prep)], "drain_rate")
                bars.append((f"{w} worker{'s' if w > 1 else ''}", label, color, st["median"], st["min"], st["max"]))
        bar_chart(OUT / "prepare-ab.svg", "Prepared hot-path statements, drain rate",
                  f"{runs['prepare-ab']['runs'][0]['jobs']:,} jobs, {runs['prepare-ab']['meta']['repeats']} repeats each, alternating order, pool 12",
                  bars, "jobs per second")
        for w in sorted({k[0] for k in g})[:1]:
            a, b = stat(g[(w, False)], "drain_rate"), stat(g[(w, True)], "drain_rate")
            headline.append(f"| Prepared vs unprepared statements, {w} worker{'s' if w > 1 else ''}, drain rate | {a['median']:,.0f} jobs/s | {b['median']:,.0f} jobs/s "
                            f"({b['median']/a['median']:.2f}x) | [raw]({runs['prepare-ab']['path']}/runs.jsonl) |")
    for kb, fig in (("batch-ab-10k", "batch-ab-10k.svg"), ("batch-ab-100k", None)):
        if kb not in runs:
            continue
        s, g, modes, ws = section_batch(runs[kb])
        md += s + [""]
        colors = {"none": ORANGE, "complete": AQUA, "all": BLUE}
        if fig:
            md += [f"![Drain rate with and without batching](docs/bench/{fig})", ""]
            charts.append(f"![Drain rate with and without batching](docs/bench/{fig})")
            line_chart(OUT / fig, f"Drain rate with and without write batching ({runs[kb]['runs'][0]['jobs']:,} jobs, pool {runs[kb]['runs'][0]['pool']})",
                       f"{runs[kb]['meta']['repeats']} repeats per point, alternating order; same machine and revision",
                       [({"none": "no batching", "complete": "completions", "all": "both batched"}[m], colors[m], [(w,) + tuple(stat(g[(w, m)], 'drain_rate')[f] for f in ('median', 'min', 'max')) for w in ws]) for m in modes],
                       "workers (log scale)", "jobs per second", ws)
        for w in ws:
            a, b = stat(g[(w, "none")], "drain_rate"), stat(g[(w, "all")], "drain_rate")
            if kb == "batch-ab-100k" and w == max(ws):
                headline.insert(0, f"| Batched claims and completions, {w} workers, 100,000 jobs, drain rate | {a['median']:,.0f} jobs/s | {b['median']:,.0f} jobs/s "
                                f"({b['median']/a['median']:.2f}x) | [raw]({runs[kb]['path']}/runs.jsonl) |")
    for ms, keys in ((5, ["handler-5ms"]), (50, ["handler-50ms-low", "handler-50ms-high"])):
        folders = [runs[k] for k in keys if k in runs]
        if not folders:
            continue
        s, g, ws, jobs = section_handler(ms, folders)
        fig = f"handler-{ms}ms.svg"
        md += s + ["", f"![Drain rate with {ms} ms handlers](docs/bench/{fig})", ""]
        series = [("ceiling", INK2, [(w, w * 1000 / ms, w * 1000 / ms, w * 1000 / ms) for w in ws])]
        for m, label, color in (("none", "no batching", ORANGE), ("all", "batched", BLUE)):
            series.append((label, color, [(w,) + tuple(stat(g[(w, m)], 'drain_rate')[f] for f in ('median', 'min', 'max')) for w in ws]))
        if ms == 5:
            w = max(ws)
            a, b = stat(g[(w, "none")], "drain_rate"), stat(g[(w, "all")], "drain_rate")
            headline.append(f"| Batching with 5 ms handlers, {w} workers, drain rate | {a['median']:,.0f} jobs/s | {b['median']:,.0f} jobs/s "
                            f"({b['median']/a['median']:.2f}x) | [raw]({folders[0]['path']}/runs.jsonl) |")
        line_chart(OUT / fig, f"Drain rate with {ms} ms handlers, pool {folders[0]['runs'][0]['pool']}",
                   f"{folders[0]['meta']['repeats']} repeats per point, alternating order; grey line = workers × 1000 / {ms}",
                   series, "workers (log scale)", "jobs per second", ws)
    if "trickle-50" in runs:
        s, g = section_trickle(runs["trickle-50"])
        md += s + ["", "![Queue wait with and without LISTEN wake-ups](docs/bench/wakeups.svg)", ""]
        bars = []
        for w in sorted({k[0] for k in g}):
            for poll, nt, label, color in ((250, False, "250 ms", ORANGE), (20, False, "20 ms", AQUA), (250, True, "LISTEN", BLUE)):
                st = stat(g[(w, float(poll), nt)], "wait_p50_ms")
                bars.append((f"{w} workers", label, color, st["median"], st["min"], st["max"]))
        bar_chart(OUT / "wakeups.svg", f"Queue wait p50 when jobs arrive one at a time ({runs['trickle-50']['runs'][0]['rate']} jobs/s)",
                  f"{runs['trickle-50']['meta']['repeats']} repeats each. 250 ms, 20 ms: polling only, at that interval. LISTEN: wake-ups plus 250 ms polling",
                  bars, "milliseconds", digits=1)
        charts.append("![Queue wait with and without LISTEN wake-ups](docs/bench/wakeups.svg)")
        t = runs["trickle-50"]
        for w in sorted({k[0] for k in g}):
            a, b = stat(g[(w, 250.0, False)], "wait_p50_ms"), stat(g[(w, 250.0, True)], "wait_p50_ms")
            headline.append(f"| Median queue wait, jobs arriving one at a time, {w} workers | {a['median']:,.1f} ms (polling every 250 ms) | {b['median']:,.1f} ms "
                            f"(LISTEN/NOTIFY) | [raw]({t['path']}/runs.jsonl) |")
    enq = [runs[k] for k in ("enqueue-notify-ab", "enqueue-notify-throttled", "enqueue-notify-more") if k in runs]
    if enq:
        s, res = section_enqueue(enq)
        md += s + [""]
        if (True, True) in res:
            off, on = res[(True, False)][0], res[(True, True)][0]
            headline.append(f"| Single-row enqueue, {enq[-1]['runs'][0]['producers']} producers, wake-up notifications throttled | {off['median']:,.0f} jobs/s (no notifications) "
                            f"| {on['median']:,.0f} jobs/s ({on['median']/off['median']:.2f}x) | [raw]({enq[-1]['path']}/runs.jsonl) |")
    cd = sorted((runs[k] for k in runs if k.startswith("pgtune")), key=lambda f: f["name"])
    if len(cd) >= 2:
        md += section_commit_delay(cd) + [""]
    if "million" in runs:
        md += section_million(runs["million"], [f for f in cd if "-commit-delay-0-" in f["name"]]) + [""]
    ab = sorted((runs[k] for k in runs if k.startswith("av-")), key=lambda f: f["name"])
    if ab:
        fix = sorted((runs[k] for k in runs if k.startswith("fix-")), key=lambda f: f["name"])
        md += section_autovacuum(ab, [runs[k] for k in ("million-migration-0003",) if k in runs], runs.get("million-sampled"), fix) + [""]
        if fix:
            bf = [x["drain_rate"] for f in fix if "before" in f["name"] for x in f["runs"]]
            af = [x["drain_rate"] for f in fix if "after" in f["name"] for x in f["runs"]]
            b_, a_ = statistics.median(bf), statistics.median(af)
            headline.insert(1, f"| Autovacuum tuned for `jobs` (migration 0003, naptime 10 s), 1,000,000 jobs, 32 workers, drain rate | {b_:,.0f} jobs/s | {a_:,.0f} jobs/s "
                               f"({a_/b_:.2f}x) | [raw]({[f for f in fix if 'after' in f['name']][0]['path']}/runs.jsonl) |")
    reg = sorted((runs[k] for k in runs if k.startswith("regress")), key=lambda f: f["name"])
    if len(reg) >= 2:
        md += section_regress(reg) + [""]
    replace_block(ROOT / "BENCHMARKS.md", "generated", "\n".join(md))
    if headline:
        replace_block(ROOT / "README.md", "bench-headline", "\n".join(
            ["| Measurement | Baseline | Result | Data |", "| --- | ---: | ---: | --- |"] + headline +
            ["", f"Local runs on {hw(any_run['meta'])}. Not a production deployment. Method and caveats: [BENCHMARKS.md](BENCHMARKS.md).",
             "", "Compare numbers within a row, not across rows. Each row's two columns were measured in the same run, alternating; "
             "different rows come from different runs, and this cloud VM's speed drifted between them "
             "(see [Confounders](BENCHMARKS.md#confounders))."] +
            ([""] + charts if charts else [])))
    print("wrote", ", ".join(sorted(p.name for p in OUT.glob("*.svg"))))


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    main(sys.argv[1:])
