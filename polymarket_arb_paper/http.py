"""Read-only HTTP helper. GET only — never posts or sends orders."""

from __future__ import annotations

import json
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

from .timeutil import iso, now

USER_AGENT = "polymarket-arb-paper/0.1 (read-only paper test; GET only)"
ALLOWED_METHODS = frozenset({"GET"})
DEFAULT_TIMEOUT = 20.0


class HttpError(RuntimeError):
    def __init__(self, url: str, status: int | None, body: str, message: str):
        super().__init__(message)
        self.url = url
        self.status = status
        self.body = body


def get_json(url: str, timeout: float = DEFAULT_TIMEOUT, retries: int = 2) -> tuple[Any, dict]:
    """Return (payload, meta) for a GET request. Refuses any other method.

    ``timeout`` is applied to DNS-excluded connect and I/O. A hung TCP or TLS
    handshake, or a server that never sends a body, must raise rather than
    block the caller indefinitely. Each retry is a fresh attempt with the same
    per-attempt timeout.
    """
    return _request_json("GET", url, timeout=timeout, retries=retries)


def _request_json(method: str, url: str, timeout: float, retries: int) -> tuple[Any, dict]:
    method = method.upper()
    if method not in ALLOWED_METHODS:
        raise PermissionError(f"blocked non-GET HTTP {method} to {url}")
    if timeout is None or float(timeout) <= 0:
        raise ValueError("HTTP timeout must be a positive number so requests cannot hang")
    timeout = float(timeout)
    last_err: Exception | None = None
    for attempt in range(retries + 1):
        fetched_at = now()
        req = urllib.request.Request(
            url,
            method="GET",
            headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
        )
        t0 = time.time()
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
                status = resp.status
                headers = {k.lower(): v for k, v in resp.headers.items()}
            elapsed = time.time() - t0
            try:
                payload = json.loads(raw.decode("utf-8")) if raw else None
            except json.JSONDecodeError as e:
                raise HttpError(url, status, raw[:500].decode("utf-8", "replace"), f"invalid JSON: {e}") from e
            meta = {
                "url": url,
                "status": status,
                "elapsed_sec": round(elapsed, 4),
                "fetched_at": iso(fetched_at),
                "fetched_at_shanghai": fetched_at.strftime("%Y-%m-%d %H:%M:%S CST"),
                "bytes": len(raw),
                "deprecation": headers.get("deprecation"),
                "warning": headers.get("warning"),
            }
            return payload, meta
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", "replace") if e.fp else ""
            last_err = HttpError(url, e.code, body[:800], f"HTTP {e.code} for {url}")
            if e.code in (400, 401, 403, 404, 405, 410, 422):
                raise last_err
        except (TimeoutError, socket.timeout) as e:
            last_err = TimeoutError(f"GET {url} timed out after {timeout}s")
            last_err.__cause__ = e
        except Exception as e:  # noqa: BLE001 — network errors are retried
            last_err = e
        if attempt < retries:
            time.sleep(0.25 * (attempt + 1))
    assert last_err is not None
    raise last_err
