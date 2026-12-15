"""Atomic JSON state writes, async throttled flushing, and off-loop logging.

File I/O is done with polymarket_arb_paper.persist.atomic_write_text
(temp file + rename) and a dedicated worker thread so the
market-websocket loop can keep reading frames.

Writes keep a generation number so a cancelled or late in-flight snapshot
cannot replace a newer one. Order log lines and dirty flags are only
dropped after a successful write; failures restore them and retry.

json.dumps of the (possibly large) arb/risk snapshots runs in the write
worker, not on the event loop. Runtime logs are queued to a background
printer thread so per-fill print() does not block websocket reads.
"""
from __future__ import annotations

import asyncio
import builtins
import concurrent.futures
import io
import json
import queue
import sys
import time
import threading
from pathlib import Path

from polymarket_arb_paper.persist import atomic_write_text

STATE_FLUSH_SEC = 1.0
FLUSH_WRITE_RETRIES = 3


# ---------- Off-loop printer (bot.log via stdout redirect) ----------

class AsyncPrinter:
    """Queue log lines and write them from a background thread.

    Formatting still happens on the caller (short strings). The blocking
    stdout/file write is what moves off the event loop.
    """

    def __init__(self, stream=None):
        self._q: queue.SimpleQueue[str | None] = queue.SimpleQueue()
        self._out = stream if stream is not None else sys.stdout
        self._stopped = threading.Event()
        self._thread = threading.Thread(target=self._run, name="bot-log", daemon=True)
        self._started = False

    def start(self) -> None:
        if not self._started:
            self._thread.start()
            self._started = True

    def write(self, text: str) -> None:
        if not text:
            return
        self._q.put(text)

    def emit(self, *args, **kwargs) -> None:
        file = kwargs.get("file", None)
        if file is not None and file is not sys.stdout and file is not sys.stderr:
            _ORIG_PRINT(*args, **kwargs)
            return
        buf = io.StringIO()
        kw = dict(kwargs)
        kw["file"] = buf
        # Use the real print for formatting only; do not write to the live stream.
        _ORIG_PRINT(*args, **kw)
        self.write(buf.getvalue())

    def _run(self) -> None:
        out = self._out
        while True:
            try:
                item = self._q.get(timeout=0.2)
            except queue.Empty:
                if self._stopped.is_set() and self._q.empty():
                    break
                continue
            chunks: list[str] = []
            sentinel = False
            if item is None:
                sentinel = True
            else:
                chunks.append(item)
            while True:
                try:
                    more = self._q.get_nowait()
                except queue.Empty:
                    break
                if more is None:
                    sentinel = True
                    break
                chunks.append(more)
            if chunks:
                try:
                    out.write("".join(chunks))
                    out.flush()
                except Exception:
                    pass
            if sentinel and self._q.empty():
                break
        # Final drain
        leftover: list[str] = []
        while True:
            try:
                more = self._q.get_nowait()
            except queue.Empty:
                break
            if more is not None:
                leftover.append(more)
        if leftover:
            try:
                out.write("".join(leftover))
                out.flush()
            except Exception:
                pass

    def close(self, timeout: float = 5.0) -> None:
        if not self._started:
            return
        self._stopped.set()
        self._q.put(None)
        self._thread.join(timeout=timeout)
        if self._thread.is_alive():
            # Best-effort drain on the caller so lines are not dropped.
            leftover: list[str] = []
            while True:
                try:
                    more = self._q.get_nowait()
                except queue.Empty:
                    break
                if more is not None:
                    leftover.append(more)
            if leftover:
                try:
                    self._out.write("".join(leftover))
                    self._out.flush()
                except Exception:
                    pass


_ORIG_PRINT = builtins.print
_default_printer: AsyncPrinter | None = None
_install_count = 0


def _async_print(*args, **kwargs) -> None:
    printer = _default_printer
    if printer is None:
        _ORIG_PRINT(*args, **kwargs)
        return
    printer.emit(*args, **kwargs)


def install_async_print(stream=None) -> AsyncPrinter:
    """Route builtins.print through a background writer. Refcounted."""
    global _default_printer, _install_count
    if _default_printer is None:
        printer = AsyncPrinter(stream=stream)
        printer.start()
        _default_printer = printer
        builtins.print = _async_print
    _install_count += 1
    return _default_printer


def uninstall_async_print() -> None:
    global _default_printer, _install_count
    if _install_count <= 0:
        return
    _install_count -= 1
    if _install_count > 0:
        return
    printer = _default_printer
    _default_printer = None
    builtins.print = _ORIG_PRINT
    if printer is not None:
        printer.close()


def atomic_write_json(path: Path | str, payload: object, *, indent: int | None = 2) -> None:
    path = Path(path)
    text = json.dumps(payload, indent=indent) + "\n"
    atomic_write_text(path, text)


def append_text(path: Path | str, text: str) -> None:
    if not text:
        return
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(text)


def _write_bundle(
    arb_path: Path | None,
    arb_text: str | None,
    risk_path: Path | None,
    risk_text: str | None,
    order_path: Path | None,
    order_text: str | None,
) -> None:
    if arb_path is not None and arb_text is not None:
        atomic_write_text(arb_path, arb_text)
    if risk_path is not None and risk_text is not None:
        atomic_write_text(risk_path, risk_text)
    if order_path is not None and order_text:
        append_text(order_path, order_text)


def _to_arb_text(payload: object | None) -> str | None:
    if payload is None:
        return None
    if isinstance(payload, str):
        return payload
    return json.dumps(payload, indent=2) + "\n"


def _to_risk_text(payload: object | None) -> str | None:
    if payload is None:
        return None
    if isinstance(payload, str):
        return payload
    return json.dumps(payload) + "\n"


class AsyncStateFlusher:
    """Coalesce ledger / risk / order-log writes off the event loop.

    - Ledger or pending-leg changes (critical) flush immediately via a worker thread.
    - Book-hash-only changes are written at most once per throttle_sec.
    - Order log lines always flush with the next flush call (and on close).
    - Identical payloads are not rewritten (compared after dumps in the worker).
    - close() / flush(force=True) always persist the latest snapshot.
    - Failed writes restore order lines and dirty flags, then retry.
    - A write generation drops stale in-flight snapshots so they cannot
      clobber a newer arb/risk file. Each batch of order lines is still
      appended exactly once (they have already left the memory buffer).
    - json.dumps of arb/risk snapshots runs in the worker thread.
    """

    def __init__(
        self,
        strategy,
        risk,
        *,
        arb_path: Path | str = "arb_state.json",
        order_path: Path | str = "orders.jsonl",
        throttle_sec: float = STATE_FLUSH_SEC,
    ):
        self.strategy = strategy
        self.risk = risk
        self.arb_path = Path(arb_path)
        self.order_path = Path(order_path)
        self.throttle_sec = float(throttle_sec)
        self._lock = asyncio.Lock()
        self._io_lock = threading.Lock()
        self._order_lines: list[str] = []
        self._last_flush_mono = 0.0
        self._last_arb_text: str | None = None
        self._last_risk_text: str | None = None
        self._critical = False
        self._idle_dirty = False
        self._delayed: asyncio.Task | None = None
        self._write_seq = 0
        self._committed_seq = 0
        self._inflight: set[concurrent.futures.Future] = set()
        self._max_retries = FLUSH_WRITE_RETRIES
        # Dedicated worker so flush_sync can wait on concurrent.futures.Future
        # (loop.run_in_executor returns an asyncio.Future, which cannot be
        # waited on with a timeout from a non-loop thread).
        self._pool = concurrent.futures.ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="state-io"
        )
        # Optional test hook: callable(seq) invoked just before taking the I/O lock
        # (after JSON serialization, which also runs in this worker).
        self._before_apply = None

    def _shutdown_pool(self, wait: bool = False) -> None:
        pool = self._pool
        if pool is None:
            return
        self._pool = None
        try:
            pool.shutdown(wait=wait, cancel_futures=False)
        except TypeError:
            pool.shutdown(wait=wait)
        except Exception:
            pass

    def __del__(self) -> None:
        try:
            self._shutdown_pool(wait=False)
        except Exception:
            pass

    def enqueue_order_line(self, line: str) -> None:
        if not line:
            return
        if not line.endswith("\n"):
            line += "\n"
        self._order_lines.append(line)

    def mark_critical(self) -> None:
        self._critical = True

    def mark_idle(self) -> None:
        self._idle_dirty = True

    def _schedule_delayed(self) -> None:
        if self._delayed is not None and not self._delayed.done():
            return

        async def _later() -> None:
            try:
                remaining = self.throttle_sec
                if self._last_flush_mono:
                    remaining = self.throttle_sec - (time.monotonic() - self._last_flush_mono)
                await asyncio.sleep(max(0.05, remaining))
                await self.flush(force=False)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                print(f"[持久化] 延迟写入失败: {e}")

        try:
            self._delayed = asyncio.get_running_loop().create_task(_later())
        except RuntimeError:
            pass

    def _peek_payloads(self) -> tuple[object, object]:
        """Take an isolated in-memory snapshot. Do not json.dumps here."""
        may = getattr(self.strategy, "may_persist_state", None)
        if callable(may) and not may():
            # Damaged arb_state.json must be left untouched.
            arb = None
        else:
            arb = self.strategy.state_dict()
        risk = self.risk.export_state()
        return arb, risk

    def _take_orders(self) -> str:
        orders = "".join(self._order_lines)
        self._order_lines.clear()
        return orders

    def _restore_orders(self, orders: str) -> None:
        if not orders:
            return
        recovered = orders.splitlines(keepends=True)
        self._order_lines[0:0] = recovered

    def _restore_after_failure(
        self,
        orders: str,
        *,
        saved_critical: bool,
        saved_idle: bool,
        saved_risk_dirty: bool,
        force: bool,
    ) -> None:
        self._restore_orders(orders)
        if saved_critical or force:
            self._critical = True
        if saved_idle:
            self._idle_dirty = True
        if saved_risk_dirty:
            self.risk._dirty = True

    def _wait_inflight_sync(self, timeout: float | None = 60.0) -> None:
        futs = list(self._inflight)
        for fut in futs:
            try:
                fut.result(timeout=timeout)
            except Exception:
                pass

    async def _wait_inflight(self, timeout: float | None = 60.0) -> None:
        futs = list(self._inflight)
        if not futs:
            return
        loop = asyncio.get_running_loop()
        deadline = None if timeout is None else (loop.time() + timeout)

        async def _one(fut: concurrent.futures.Future) -> None:
            if fut.done():
                return
            remaining = None if deadline is None else max(0.0, deadline - loop.time())
            try:
                await asyncio.wait_for(asyncio.shield(asyncio.wrap_future(fut)), timeout=remaining)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                self._await_submitted_sync(fut, timeout=remaining)
            except Exception:
                pass

        await asyncio.gather(*(_one(fut) for fut in futs), return_exceptions=True)

    def _apply_write(
        self,
        seq: int,
        arb_path: Path | None,
        arb_payload: object | None,
        risk_path: Path | None,
        risk_payload: object | None,
        order_path: Path | None,
        order_text: str | None,
        *,
        skip_identical: bool = True,
    ) -> None:
        # Serialize off the event loop (this method runs in the write worker
        # or, for flush_sync, on the calling thread after in-flight writes).
        arb_text = _to_arb_text(arb_payload) if arb_path is not None else None
        risk_text = _to_risk_text(risk_payload) if risk_path is not None else None
        hook = self._before_apply
        if hook is not None:
            hook(seq)
        with self._io_lock:
            stale = seq < self._committed_seq
            if not stale:
                write_arb = arb_path is not None and arb_text is not None
                write_risk = risk_path is not None and risk_text is not None
                if write_arb and skip_identical and arb_text == self._last_arb_text:
                    write_arb = False
                if write_risk and skip_identical and risk_text == self._last_risk_text:
                    write_risk = False
                if write_arb or write_risk:
                    _write_bundle(
                        arb_path if write_arb else None,
                        arb_text if write_arb else None,
                        risk_path if write_risk else None,
                        risk_text if write_risk else None,
                        None,
                        None,
                    )
                if write_arb:
                    self._last_arb_text = arb_text
                if write_risk:
                    self._last_risk_text = risk_text
                if seq > self._committed_seq:
                    self._committed_seq = seq
            # This batch left the memory buffer when the write was submitted.
            # A later snapshot will not include it, so always append even if
            # the arb/risk snapshot itself is stale.
            if order_path is not None and order_text:
                append_text(order_path, order_text)

    def _submit_write(
        self,
        arb_path: Path | None,
        arb_payload: object | None,
        risk_path: Path | None,
        risk_payload: object | None,
        order_path: Path | None,
        order_text: str | None,
        *,
        skip_identical: bool = True,
    ) -> concurrent.futures.Future:
        self._write_seq += 1
        seq = self._write_seq

        def job() -> None:
            self._apply_write(
                seq,
                arb_path,
                arb_payload,
                risk_path,
                risk_payload,
                order_path,
                order_text,
                skip_identical=skip_identical,
            )

        if self._pool is None:
            self._pool = concurrent.futures.ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="state-io"
            )
        fut = self._pool.submit(job)
        self._inflight.add(fut)
        fut.add_done_callback(lambda f: self._inflight.discard(f))
        return fut

    def _await_submitted_sync(self, fut: concurrent.futures.Future, timeout: float | None = 60.0) -> None:
        """Block the current thread until *fut* finishes. Not cancellable by asyncio."""
        fut.result(timeout=timeout)

    async def _await_fut(self, fut: concurrent.futures.Future) -> None:
        # wrap_future does not consume a default-executor thread (to_thread would,
        # and can deadlock if the write job is queued on the same pool).
        try:
            await asyncio.shield(asyncio.wrap_future(fut))
        except asyncio.CancelledError:
            # The worker keeps running. Block here so a cancelled close/delayed
            # task cannot abandon the write and let it finish later.
            try:
                self._await_submitted_sync(fut)
            except Exception:
                raise
            raise

    def flush_sync(self) -> None:
        """Blocking flush; waits for in-flight thread writes, then uses the same I/O lock."""
        self._wait_inflight_sync()
        arb_payload, risk_payload = self._peek_payloads()
        orders = self._take_orders()
        saved_critical = self._critical
        saved_idle = self._idle_dirty
        saved_risk_dirty = bool(getattr(self.risk, "_dirty", False))
        self._critical = False
        self._idle_dirty = False
        if saved_risk_dirty:
            self.risk._dirty = False
        self._write_seq += 1
        seq = self._write_seq
        last_exc: Exception | None = None
        for attempt in range(1, self._max_retries + 1):
            try:
                self._apply_write(
                    seq,
                    self.arb_path,
                    arb_payload,
                    Path(self.risk.state_path),
                    risk_payload,
                    self.order_path if orders else None,
                    orders or None,
                    skip_identical=False,
                )
                last_exc = None
                break
            except Exception as e:  # noqa: BLE001
                last_exc = e
                if attempt < self._max_retries:
                    print(f"[持久化] 同步写入失败，第 {attempt} 次重试: {e}")
                    time.sleep(0.05 * attempt)
                    continue
                self._restore_after_failure(
                    orders,
                    saved_critical=saved_critical,
                    saved_idle=saved_idle,
                    saved_risk_dirty=saved_risk_dirty,
                    force=True,
                )
                print(f"[持久化] 同步写入失败，已重试 {self._max_retries} 次: {e}")
                raise
        self._last_flush_mono = time.monotonic()

    async def flush(self, force: bool = False) -> None:
        async with self._lock:
            while True:
                now = time.monotonic()
                has_orders = bool(self._order_lines)
                risk_dirty = bool(getattr(self.risk, "_dirty", False))
                critical = self._critical or force
                idle = self._idle_dirty

                if not critical and not has_orders and not force:
                    if not idle and not risk_dirty:
                        return
                    if idle and self._last_flush_mono and (now - self._last_flush_mono) < self.throttle_sec:
                        self._schedule_delayed()
                        return

                write_arb = force or critical or idle or self._last_arb_text is None
                write_risk = force or critical or idle or risk_dirty or self._last_risk_text is None
                if not write_arb and not write_risk and not has_orders:
                    self._critical = False
                    self._idle_dirty = False
                    if risk_dirty:
                        self.risk._dirty = False
                    return

                arb_payload, risk_payload = self._peek_payloads()
                orders = self._take_orders()
                saved_critical = self._critical
                saved_idle = self._idle_dirty
                saved_risk_dirty = risk_dirty
                self._critical = False
                self._idle_dirty = False
                if saved_risk_dirty:
                    self.risk._dirty = False

                last_exc: Exception | None = None
                cancelled = False
                for attempt in range(1, self._max_retries + 1):
                    fut = None
                    try:
                        fut = self._submit_write(
                            self.arb_path if write_arb else None,
                            arb_payload if write_arb else None,
                            Path(self.risk.state_path) if write_risk else None,
                            risk_payload if write_risk else None,
                            self.order_path if orders else None,
                            orders or None,
                            skip_identical=not force,
                        )
                        await self._await_fut(fut)
                        last_exc = None
                        break
                    except asyncio.CancelledError:
                        cancelled = True
                        if fut is not None and not fut.done():
                            try:
                                self._await_submitted_sync(fut)
                                last_exc = None
                            except Exception as e:  # noqa: BLE001
                                last_exc = e
                        elif fut is not None:
                            try:
                                fut.result()
                                last_exc = None
                            except Exception as e:  # noqa: BLE001
                                last_exc = e
                        break
                    except Exception as e:  # noqa: BLE001
                        last_exc = e
                        if attempt < self._max_retries:
                            print(f"[持久化] 写入失败，第 {attempt} 次重试: {e}")
                            await asyncio.sleep(0.05 * attempt)
                            continue
                        print(f"[持久化] 写入失败，已重试 {self._max_retries} 次: {e}")
                        break

                if last_exc is not None:
                    self._restore_after_failure(
                        orders,
                        saved_critical=saved_critical,
                        saved_idle=saved_idle,
                        saved_risk_dirty=saved_risk_dirty,
                        force=force,
                    )
                    if cancelled:
                        raise asyncio.CancelledError
                    raise last_exc

                self._last_flush_mono = time.monotonic()

                if cancelled:
                    raise asyncio.CancelledError

                if self._critical or self._order_lines or (force and self._idle_dirty):
                    continue
                if self._idle_dirty and not force:
                    self._schedule_delayed()
                return

    async def close(self) -> None:
        delayed = self._delayed
        self._delayed = None
        if delayed is not None and not delayed.done():
            delayed.cancel()
            try:
                await delayed
            except (asyncio.CancelledError, Exception):
                pass
        # Any write the cancelled task already handed to a worker must finish
        # (or fail and restore) before we take the final snapshot.
        # Wait without the default executor: those writes may already occupy it.
        await self._wait_inflight()
        await self.flush(force=True)
        self._shutdown_pool(wait=True)
