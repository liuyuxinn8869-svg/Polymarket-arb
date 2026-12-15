"""出口 IP 封锁自检（原骨架 gamma.py 中的检查独立出来）。

失败必须闭开：检查失败、响应为空或无法判断时，不得视为通过。
本模块不实现、不建议任何绕过封锁的方法。
官方 geoblock 探测使用 curl（Windows 上优先 curl.exe），无自定义 User-Agent、无代理。
缺少 curl 时闭开并报错，不回退到 urllib。
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from dataclasses import dataclass
from typing import Any


GEOBLOCK_URL = "https://polymarket.com/api/geoblock"
CURL_MAX_TIME_SEC = 10
CURL_PROCESS_TIMEOUT_SEC = 15


@dataclass(frozen=True)
class GeoCheckResult:
    ok: bool
    data: Any = None
    error: str | None = None
    blocked: bool = False


def _find_curl() -> str | None:
    """Locate curl. On Windows prefer curl.exe to avoid the Invoke-WebRequest alias."""
    if sys.platform == "win32":
        return shutil.which("curl.exe") or shutil.which("curl")
    return shutil.which("curl")


def _proxy_stripped_env() -> dict[str, str]:
    """Copy the process environment without proxy variables."""
    env = os.environ.copy()
    for key in list(env):
        if key.lower() in {"http_proxy", "https_proxy", "all_proxy", "no_proxy", "ftp_proxy"}:
            env.pop(key, None)
    return env


def _curl_get(url: str) -> tuple[int | None, bytes, str | None]:
    """GET url with curl. Returns (http_status, body, transport_error).

    transport_error is set when curl cannot be run or no HTTP response is obtained.
    This never falls back to urllib.
    """
    curl_bin = _find_curl()
    if not curl_bin:
        return None, b"", "curl not found; geoblock check requires curl and will not fall back to urllib"
    try:
        completed = subprocess.run(
            [
                curl_bin,
                "--silent",
                "--show-error",
                "--noproxy",
                "*",
                "--max-time",
                str(CURL_MAX_TIME_SEC),
                "--write-out",
                "\n%{http_code}",
                url,
            ],
            capture_output=True,
            timeout=CURL_PROCESS_TIMEOUT_SEC,
            env=_proxy_stripped_env(),
        )
    except FileNotFoundError:
        return None, b"", "curl not found; geoblock check requires curl and will not fall back to urllib"
    except subprocess.TimeoutExpired:
        return None, b"", "curl geoblock request timed out"
    except Exception as e:
        return None, b"", f"curl geoblock request failed: {e}"

    # write-out is a trailing newline plus the 3-digit status (no NUL: subprocess rejects it in argv).
    stdout = completed.stdout or b""
    stderr = (completed.stderr or b"").decode("utf-8", errors="replace").strip()

    if b"\n" in stdout:
        raw, status_bytes = stdout.rsplit(b"\n", 1)
        try:
            status = int(status_bytes.decode("ascii").strip())
        except ValueError:
            return None, raw, f"curl returned unreadable HTTP status: {status_bytes!r}"
    else:
        raw = stdout
        if completed.returncode != 0:
            return None, raw, stderr or f"curl exited with code {completed.returncode}"
        return None, raw, "curl did not report an HTTP status"

    if status == 0:
        return None, raw, stderr or "curl did not receive an HTTP response"
    return status, raw, None


def _body_snippet(raw: bytes, limit: int = 200) -> str:
    text = raw.decode("utf-8", errors="replace").strip()
    if len(text) > limit:
        return text[:limit] + "..."
    return text


def check_geoblock() -> GeoCheckResult:
    """Probe Polymarket's official geoblock endpoint with curl. Never treat failure as a pass."""
    status, raw, transport_error = _curl_get(GEOBLOCK_URL)
    if transport_error:
        return GeoCheckResult(ok=False, error=transport_error)
    if status != 200:
        snippet = _body_snippet(raw)
        extra = f": {snippet}" if snippet else ""
        return GeoCheckResult(ok=False, error=f"HTTP {status}{extra}")
    if not raw:
        return GeoCheckResult(ok=False, error="empty geoblock response")
    try:
        data = json.loads(raw)
    except Exception as e:
        return GeoCheckResult(ok=False, error=f"invalid geoblock JSON: {e}")

    if not isinstance(data, dict):
        return GeoCheckResult(ok=False, data=data, error=f"invalid geoblock payload: {type(data).__name__}")
    if "blocked" not in data:
        return GeoCheckResult(ok=False, data=data, error="geoblock response missing 'blocked' field")
    if data.get("blocked") is True:
        return GeoCheckResult(
            ok=False,
            data=data,
            error=f"出口 IP 被 Polymarket 封锁: {data}",
            blocked=True,
        )
    if data.get("blocked") is False:
        return GeoCheckResult(ok=True, data=data)
    return GeoCheckResult(ok=False, data=data, error=f"unrecognized geoblock 'blocked' value: {data.get('blocked')!r}")


def apply_geoblock_result(result: GeoCheckResult, dry_run: bool) -> GeoCheckResult:
    """Print the outcome and, in live mode, refuse to start on a failed check."""
    if result.ok:
        print(f"geoblock 检查通过: {result.data}")
        return result
    if result.blocked:
        raise SystemExit(result.error)
    print(f"[警告] geoblock 检查失败: {result.error}（未视为通过）")
    if dry_run:
        print("[警告] DRY-RUN 模式继续运行，但不把这次失败的检查当作通过。")
        return result
    raise SystemExit(f"实盘模式拒绝启动：geoblock 检查未通过: {result.error}")
