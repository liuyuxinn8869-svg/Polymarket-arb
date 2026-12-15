#!/usr/bin/env python3
"""One-shot: official-merge shadow_merged pairs already credited on the ledger.

Does NOT start main.py. Does NOT place orders. Does NOT redeem.
Does NOT re-credit cash (shadow merge already booked cash).
Clears/reduces shadow_merged only after merge wait() succeeds.
"""
from __future__ import annotations

import json
import os
import shutil
import sys
import time
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))

# Force live client for merge only; do not rewrite .env on disk.
# Caller should leave DRY_RUN=false on disk; we never start the trading loop.


def d(x) -> Decimal:
    return Decimal(str(x))


def _q(x: Decimal) -> Decimal:
    return d(x).quantize(Decimal("0.000001"))


def assert_main_not_running() -> None:
    import subprocess
    out = subprocess.check_output(["ps", "aux"], text=True)
    for line in out.splitlines():
        if "python3 -u main.py" in line or ("python" in line and "main.py" in line and "merge_shadow" not in line):
            # ignore grep and this script
            if "merge_shadow_lag_once" in line or "grep" in line:
                continue
            if "main.py" in line and "python" in line:
                raise SystemExit(f"ABORT: trading process appears running: {line[:160]}")


def resolve_live_state_path() -> Path:
    """Live arb_state.json per run_paths.py (program root or data/live/).

    If both the root and data/live/ look like live state, refuse to guess
    (AmbiguousLiveStateError propagates to the caller).
    """
    from run_paths import state_paths

    return state_paths(False, ROOT).arb_state


def backup_state(ts: str, state_path: Path | None = None) -> Path:
    bak_dir = ROOT / f"backups-shadow-merge-{ts}-shanghai"
    bak_dir.mkdir(parents=True, exist_ok=True)
    base = Path(state_path).parent if state_path is not None else ROOT
    for name in ("arb_state.json", "risk_state.json", "orders.jsonl"):
        src = base / name
        if src.exists():
            shutil.copy2(src, bak_dir / name)
    return bak_dir


def identity_ok(ledger: dict) -> tuple[bool, str]:
    cash = d(ledger["cash"])
    sc = d(ledger["starting_cash"])
    rp = d(ledger["realized_pnl"])
    inv = Decimal("0")
    for p in (ledger.get("positions") or {}).values():
        inv += d(p.get("up_cost", 0)) + d(p.get("down_cost", 0))
    left = cash + inv
    right = sc + rp
    return left == right, f"cash({cash})+inv({inv})={left} vs start({sc})+rp({rp})={right}"


def parse_key(key: str):
    # asset-tf:start
    left, _, start_s = key.partition(":")
    asset, _, tf = left.partition("-")
    return asset, tf, int(start_s)


def main() -> int:
    from datetime import datetime
    from zoneinfo import ZoneInfo

    ts = datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y%m%d-%H%M%S")
    assert_main_not_running()
    from run_paths import AmbiguousLiveStateError
    try:
        state_path = resolve_live_state_path()
    except AmbiguousLiveStateError as e:
        print(f"[merge-once] ABORT: {e}")
        return 7
    if not state_path.exists():
        print(f"[merge-once] ABORT: live arb_state.json not found at {state_path}")
        return 7
    print(f"[merge-once] state={state_path}")
    bak = backup_state(ts, state_path)
    print(f"[merge-once] backup={bak}")

    data = json.loads(state_path.read_text())
    ledger = data["ledger"]
    ok, msg = identity_ok(ledger)
    print(f"[merge-once] identity_before ok={ok} {msg}")
    if not ok:
        print("[merge-once] ABORT identity broken")
        return 2
    cash_before = d(ledger["cash"])
    sc_before = d(ledger["starting_cash"])
    rp_before = d(ledger["realized_pnl"])
    print(f"[merge-once] ledger cash={cash_before} starting_cash={sc_before} realized_pnl={rp_before}")

    shadow = {k: d(v) for k, v in (data.get("shadow_merged") or {}).items() if d(v) > 0}
    print(f"[merge-once] shadow_merged_count={len(shadow)} total={sum(shadow.values())}")
    for k, v in shadow.items():
        print(f"[merge-once] shadow {k} shares={v}")

    # Import after chdir so .env loads from project root.
    from config import cfg
    from execution import LiveExecutor, collect_paginated_items, open_order_as_dict
    from polymarket_arb_paper.markets import discover
    from polymarket_arb_paper.persist import atomic_write_text

    if cfg.dry_run:
        print("[merge-once] ABORT: DRY_RUN=true on disk; refuse to build live merge client")
        return 3
    cfg.validate()

    ex = LiveExecutor(cfg, log_path=str(ROOT / "orders-merge-once.jsonl"))
    sizes, cash, marks = ex.fetch_account_snapshot()
    if sizes is None:
        print("[merge-once] ABORT: official positions snapshot incomplete")
        return 4
    print(f"[merge-once] official_cash_before={cash}")
    print(f"[merge-once] official_position_tokens={len(sizes)}")

    token_map = data.get("token_map") or {}
    results = []
    stop = False
    for key, credit in list(shadow.items()):
        if stop:
            break
        tm = token_map.get(key) or {}
        up_tok = str(tm.get("Up") or "")
        down_tok = str(tm.get("Down") or "")
        if not up_tok or not down_tok:
            results.append({"key": key, "attempt": "0", "status": "skip", "reason": "token_map missing Up/Down"})
            print(f"[merge-once] SKIP {key}: token_map missing Up/Down")
            continue
        off_up = d(sizes.get(up_tok, 0))
        off_down = d(sizes.get(down_tok, 0))
        pairable = min(credit, off_up, off_down)
        print(
            f"[merge-once] {key} credit={credit} official_up={off_up} official_down={off_down} pairable={pairable}"
        )
        if pairable <= 0:
            reason = "no_official_pair"
            if off_up <= 0 and off_down <= 0:
                reason = "official_both_zero"
            elif off_up <= 0 or off_down <= 0:
                reason = "official_one_side_missing"
            results.append({
                "key": key, "attempt": str(pairable), "status": "skip",
                "reason": reason, "official_up": str(off_up), "official_down": str(off_down),
            })
            continue
        try:
            asset, tf, start = parse_key(key)
            market = discover(tf, start, asset=asset, include_clob=False)
            cid = str(market.condition_id or "")
        except Exception as e:  # noqa: BLE001
            results.append({
                "key": key, "attempt": str(pairable), "status": "skip",
                "reason": f"condition_lookup_failed:{type(e).__name__}",
            })
            print(f"[merge-once] SKIP {key}: condition lookup failed ({type(e).__name__})")
            continue
        if not cid:
            results.append({
                "key": key, "attempt": str(pairable), "status": "skip",
                "reason": "missing_condition_id",
            })
            print(f"[merge-once] SKIP {key}: missing condition_id")
            continue

        print(f"[merge-once] MERGING {key} shares={pairable} slug={getattr(market, 'slug', '')}")
        try:
            resp = ex.merge_positions(
                condition_id=cid,
                shares=pairable,
                metadata=f"shadow-lag merge {key}",
            )
        except Exception as e:  # noqa: BLE001
            resp = {"ok": False, "error": f"{type(e).__name__}: {e}", "shares": None}
        ok = bool(isinstance(resp, dict) and resp.get("ok"))
        err = ""
        if isinstance(resp, dict):
            err = str(resp.get("error") or "")
        # Never print condition_id / tx / addresses.
        if not ok:
            results.append({
                "key": key, "attempt": str(pairable), "status": "fail",
                "reason": err or "merge_failed",
            })
            print(f"[merge-once] FAIL {key}: {err or 'merge_failed'}; stopping further merges")
            stop = True
            break

        merged = pairable
        raw = resp.get("shares") if isinstance(resp, dict) else None
        if raw is not None:
            try:
                got = d(raw)
                if got > 0:
                    merged = got if got <= pairable else pairable
            except Exception:
                pass
        # Reduce shadow credit only; do NOT touch cash/realized/starting_cash.
        remain = credit - merged
        if remain <= 0:
            shadow.pop(key, None)
            data.setdefault("shadow_merged", {}).pop(key, None)
        else:
            shadow[key] = remain
            data.setdefault("shadow_merged", {})[key] = str(remain)
        # Persist after each success.
        data["shadow_merged"] = {k: str(v) for k, v in shadow.items() if v > 0}
        # Keep cash numbers unchanged.
        assert d(data["ledger"]["cash"]) == cash_before
        assert d(data["ledger"]["starting_cash"]) == sc_before
        assert d(data["ledger"]["realized_pnl"]) == rp_before
        ok_id, id_msg = identity_ok(data["ledger"])
        if not ok_id:
            print(f"[merge-once] ABORT identity broke after merge: {id_msg}")
            return 5
        atomic_write_text(state_path, json.dumps(data, ensure_ascii=False, indent=2) + "\n")
        results.append({
            "key": key, "attempt": str(pairable), "merged": str(merged),
            "status": "ok", "reason": "", "shadow_remain": str(shadow.get(key, 0)),
        })
        print(f"[merge-once] OK {key} merged={merged} shadow_remain={shadow.get(key, 0)}")
        # Refresh official sizes for next pair.
        sizes2, cash2, _marks2 = ex.fetch_account_snapshot()
        if sizes2 is not None:
            sizes = sizes2
        if cash2 is not None:
            cash = cash2
            print(f"[merge-once] official_cash_now={cash}")

    # Final snapshot
    sizes_f, cash_f, _ = ex.fetch_account_snapshot()
    data = json.loads(state_path.read_text())
    led = data["ledger"]
    ok_id, id_msg = identity_ok(led)
    sm = data.get("shadow_merged") or {}
    sm_total = sum(d(v) for v in sm.values())
    print("[merge-once] ==== SUMMARY ====")
    print(f"[merge-once] backup={bak}")
    print(f"[merge-once] ledger_cash_before={cash_before} after={led['cash']}")
    print(f"[merge-once] starting_cash={led['starting_cash']} realized_pnl={led['realized_pnl']}")
    print(f"[merge-once] identity_ok={ok_id} {id_msg}")
    print(f"[merge-once] official_cash_before_run={cash} final_official_cash={cash_f}")
    print(f"[merge-once] shadow_merged_remaining_total={sm_total} entries={sm}")
    gap = None
    if cash_f is not None:
        gap = d(led["cash"]) - d(cash_f)
        print(f"[merge-once] cash_gap_ledger_minus_official={gap}")
    for r in results:
        print(f"[merge-once] result {r}")
    assert_main_not_running()
    print("[merge-once] main.py still not running")
    return 0 if not any(r.get("status") == "fail" for r in results) else 6


if __name__ == "__main__":
    raise SystemExit(main())
