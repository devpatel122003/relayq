"""Submit a job for an order, safely retryable.

The key comes from the business operation (the order id), not from a random
value per call, so running this script twice still creates one job.

    python3 example_retry.py 42
"""
import sys

from relayq_client import Client, Conflict, WaitTimeout

order_id = sys.argv[1] if len(sys.argv) > 1 else "42"
c = Client()
job = c.submit("demo", key=f"order-{order_id}", payload={"order": int(order_id), "amount_cents": 700})
print("job", job["id"], "created" if job["created"] else "already existed")
try:
    print(c.wait(job["id"], timeout=20))
except WaitTimeout as e:
    print("not finished yet; last seen:", e.job)
except Conflict:
    print("this order id was already submitted with a different payload")
