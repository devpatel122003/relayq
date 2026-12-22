"""Minimal RelayQ client (Python 3.9+, standard library only).

submit() retries connection errors and 502/503/504 with the same body, so the
idempotency key makes a retry after a lost response return the original job.
"""
from __future__ import annotations

import json
import random
import time
import urllib.error
import urllib.request
from typing import Any, Optional

__all__ = [
    "Client", "RelayQError", "InvalidRequest", "PayloadTooLarge", "Conflict", "NotFound",
    "AlreadyFinished", "Unavailable", "WaitTimeout",
]


class RelayQError(Exception):
    """An error response from the API."""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(f"{status} {code}: {message}")
        self.status, self.code, self.message = status, code, message


class InvalidRequest(RelayQError): pass
class PayloadTooLarge(RelayQError): pass
class Conflict(RelayQError): pass
class NotFound(RelayQError): pass
class AlreadyFinished(RelayQError): pass
class Unavailable(RelayQError): pass


class WaitTimeout(Exception):
    """The job did not reach a final state before the timeout."""

    def __init__(self, job: Optional[dict]):
        super().__init__("timed out waiting for job")
        self.job = job


_BY_CODE = {
    "invalid_request": InvalidRequest, "confirmation_required": InvalidRequest,
    "payload_too_large": PayloadTooLarge, "conflict": Conflict, "not_found": NotFound,
    "already_finished": AlreadyFinished, "unavailable": Unavailable,
}
TERMINAL = {"succeeded", "dead", "cancelled"}


class Client:
    def __init__(self, base_url: str = "http://127.0.0.1:8080", timeout: float = 10.0, max_retries: int = 4):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.max_retries = max_retries

    def _call(self, method: str, path: str, body: Any = None) -> dict:
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(self.base_url + path, data=data, method=method,
                                     headers={"Accept": "application/json", "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as res:
                return json.loads(res.read() or b"{}")
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                err = json.loads(raw).get("error", {})
            except ValueError:
                err = {}
            code = err.get("code") or {404: "not_found", 413: "payload_too_large", 502: "unavailable",
                                       503: "unavailable", 504: "unavailable"}.get(e.code, f"http_{e.code}")
            raise _BY_CODE.get(code, RelayQError)(e.code, code, err.get("message") or e.reason) from None

    def submit(self, queue: str, key: str, payload: Any, *, priority: int = 0, delay_ms: int = 0,
               max_attempts: Optional[int] = None) -> dict:
        """Enqueue a job. Returns {"id", "created", "status"}."""
        body = {"queue": queue, "key": key, "payload": payload, "priority": priority, "delay_ms": delay_ms}
        if max_attempts:
            body["max_attempts"] = max_attempts
        for attempt in range(self.max_retries + 1):
            try:
                return self._call("POST", "/jobs", body)
            except (Unavailable, urllib.error.URLError, ConnectionError, TimeoutError):
                if attempt == self.max_retries:
                    raise
                base = 0.1 * 2 ** attempt
                time.sleep(base / 2 + random.random() * base / 2)
        raise AssertionError("unreachable")

    def get(self, job_id: int) -> dict:
        return self._call("GET", f"/jobs/{int(job_id)}")

    def cancel(self, job_id: int) -> dict:
        """Cancel a queued job or ask a running one to stop. Raises AlreadyFinished."""
        return self._call("POST", f"/jobs/{int(job_id)}/cancel")

    def wait(self, job_id: int, timeout: float = 30.0) -> dict:
        """Poll until the job is final. Raises WaitTimeout after `timeout` seconds."""
        deadline = time.monotonic() + timeout
        delay, job = 0.1, None
        while True:
            try:
                job = self.get(job_id)
                if job["status"] in TERMINAL:
                    return job
            except (Unavailable, urllib.error.URLError, ConnectionError, TimeoutError):
                pass
            left = deadline - time.monotonic()
            if left <= 0:
                raise WaitTimeout(job)
            time.sleep(min(delay, left))
            delay = min(delay * 2, 2.0)
