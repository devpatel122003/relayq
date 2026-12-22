import json
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import relayq_client as rq


class Fake(BaseHTTPRequestHandler):
    """Scripted responses: each request pops the next (status, body)."""
    script: list = []
    seen: list = []

    def _reply(self):
        n = int(self.headers.get("Content-Length") or 0)
        Fake.seen.append((self.command, self.path, self.rfile.read(n).decode()))
        status, body = Fake.script.pop(0) if Fake.script else (200, {"id": 1, "status": "running"})
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = _reply

    def log_message(self, *a):
        pass


class ClientTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv = ThreadingHTTPServer(("127.0.0.1", 0), Fake)
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()
        cls.c = rq.Client(f"http://127.0.0.1:{cls.srv.server_port}", timeout=2)

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()

    def setUp(self):
        Fake.script, Fake.seen = [], []

    def test_submit_retries_unavailable_with_same_key(self):
        down = (503, {"error": {"code": "unavailable", "message": "db down"}})
        Fake.script = [down, down, (200, {"id": 7, "created": True, "status": "ready"})]
        r = self.c.submit("demo", "order-42", {"amount_cents": 700})
        self.assertEqual(r["id"], 7)
        self.assertEqual(len(Fake.seen), 3)
        self.assertEqual(len({body for _, _, body in Fake.seen}), 1, "every retry must send the same key and payload")

    def test_typed_errors(self):
        Fake.script = [(409, {"error": {"code": "conflict", "message": "different payload"}}),
                       (404, {"error": {"code": "not_found", "message": "no job"}}),
                       (409, {"error": {"code": "already_finished", "message": "job is already succeeded"}}),
                       (400, {"error": {"code": "invalid_request", "message": "key is required"}})]
        with self.assertRaises(rq.Conflict):
            self.c.submit("demo", "k", 1)
        with self.assertRaises(rq.NotFound):
            self.c.get(9)
        with self.assertRaises(rq.AlreadyFinished):
            self.c.cancel(1)
        with self.assertRaises(rq.InvalidRequest) as e:
            self.c.submit("demo", "", 1)
        self.assertEqual(e.exception.status, 400)

    def test_wait_is_bounded(self):
        start = time.monotonic()
        with self.assertRaises(rq.WaitTimeout) as e:
            self.c.wait(1, timeout=0.5)
        self.assertLess(time.monotonic() - start, 2)
        self.assertEqual(e.exception.job["status"], "running")

    def test_wait_returns_final_state(self):
        Fake.script = [(200, {"id": 1, "status": "running"}), (200, {"id": 1, "status": "succeeded"})]
        self.assertEqual(self.c.wait(1, timeout=5)["status"], "succeeded")


if __name__ == "__main__":
    unittest.main()
