// Submit a job for an order, safely retryable: the key comes from the order id.
//   node dist/example.js 42
import { Client, RelayQError, WaitTimeoutError } from "./index.js";

// Avoids a dependency on @types/node for one line of argv/env access.
declare const process: { argv: string[]; env: Record<string, string | undefined> };

const orderId = Number(process.argv[2] ?? 42);
const c = new Client(process.env.RELAYQ_API ?? "http://127.0.0.1:8080");
try {
  const r = await c.submit({ queue: "demo", key: `order-${orderId}`, payload: { order: orderId, amount_cents: 700 } });
  console.log(`job ${r.id} ${r.created ? "created" : "already existed"}`);
  console.log(await c.wait(r.id, 20_000));
} catch (e) {
  if (e instanceof WaitTimeoutError) console.log("not finished yet; last seen:", e.job);
  else if (e instanceof RelayQError && e.code === "conflict") console.log("order already submitted with a different payload");
  else throw e;
}
