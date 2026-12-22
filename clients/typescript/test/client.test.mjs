import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { Client, RelayQError, WaitTimeoutError } from "../dist/index.js";

let script = [];
let seen = [];
let server;
let c;

before(async () => {
  server = createServer((req, res) => {
    let body = "";
    req.on("data", (d) => (body += d));
    req.on("end", () => {
      seen.push({ method: req.method, url: req.url, body });
      const [status, payload] = script.shift() ?? [200, { id: 1, status: "running" }];
      res.writeHead(status, { "Content-Type": "application/json" });
      res.end(JSON.stringify(payload));
    });
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  c = new Client(`http://127.0.0.1:${server.address().port}`, { requestTimeoutMs: 2000 });
});
after(() => server.close());
const reset = () => { script = []; seen = []; };

test("submit retries 503 with the same key and payload", async () => {
  reset();
  const down = [503, { error: { code: "unavailable", message: "db down" } }];
  script = [down, down, [200, { id: 7, created: true, status: "ready" }]];
  const r = await c.submit({ queue: "demo", key: "order-42", payload: { amount_cents: 700 } });
  assert.equal(r.id, 7);
  assert.equal(seen.length, 3);
  assert.equal(new Set(seen.map((s) => s.body)).size, 1);
});

test("errors are typed by code", async () => {
  reset();
  script = [[409, { error: { code: "conflict", message: "different payload" } }], [404, {}]];
  await assert.rejects(c.submit({ queue: "demo", key: "k", payload: 1 }), (e) => e instanceof RelayQError && e.code === "conflict");
  await assert.rejects(c.get(9), (e) => e instanceof RelayQError && e.code === "not_found" && e.status === 404);
});

test("wait is bounded and returns the last seen job", async () => {
  reset();
  const start = Date.now();
  await assert.rejects(c.wait(1, 400), (e) => e instanceof WaitTimeoutError && e.job.status === "running");
  assert.ok(Date.now() - start < 2000);
});

test("wait returns once the job is final", async () => {
  reset();
  script = [[200, { id: 1, status: "running" }], [200, { id: 1, status: "succeeded" }]];
  assert.equal((await c.wait(1, 5000)).status, "succeeded");
});
