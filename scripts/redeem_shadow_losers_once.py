#!/usr/bin/env python3
"""One-shot: redeem settled official residual shares for shadow_merged keys.

Does NOT start main.py. Does NOT place orders. Does NOT merge.
Does NOT re-credit ledger cash/realized (already booked locally).
Clears shadow_merged only after redeem wait() succeeds.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))


def d(x) -> Decimal:
    return Decimal(str(x))


def assert_main_not_running() -> None:
    out = subprocess.check_output(["ps", "aux"], text=True)
    for line in out.splitlines():
        if "redeem_shadow_losers_once" in line:
            continue
        if "merge_shadow_lag_once" in line:
            continue
        if "python" in line and "main.py" in line:
            raise SystemExit(f"ABORT: trading process appears running: {line[:160]}")


def resolve_live_state_path() -> Path:
    """Live arb_state.json per run_paths.py (program root or data/live/).

    If both the root and data/live/ look like live state, refuse to guess
    (AmbiguousLiveStateError propagates to the caller).
    """
    from run_paths import state_paths

    return state_paths(False, ROOT).arb_state


def backup_state(ts: str, state_path: Path | None = None) -> Path:
    bak_dir = ROOT / f"backups-redeem-losers-{ts}-shanghai"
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
    left, _, start_s = key.partition(":")
    asset, _, tf = left.partition("-")
    return asset, tf, int(start_s)


def main() -> int:
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from polymarket_arb_paper.persist import atomic_write_text

    ts = datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y%m%d-%H%M%S")
    assert_main_not_running()
    from run_paths import AmbiguousLiveStateError
    try:
        state_path = resolve_live_state_path()
    except AmbiguousLiveStateError as e:
        print(f"[redeem-once] ABORT: {e}")
        return 7
    if not state_path.exists():
        print(f"[redeem-once] ABORT: live arb_state.json not found at {state_path}")
        return 7
    print(f"[redeem-once] state={state_path}")
    bak = backup_state(ts, state_path)
    print(f"[redeem-once] backup={bak}")

    data = json.loads(state_path.read_text())
    ledger = data["ledger"]
    ok, msg = identity_ok(ledger)
    print(f"[redeem-once] identity_before ok={ok} {msg}")
    if not ok:
        print("[redeem-once] ABORT identity broken")
        return 2

    cash_before = d(ledger["cash"])
    sc_before = d(ledger["starting_cash"])
    rp_before = d(ledger["realized_pnl"])
    n_redeems_before = int(ledger.get("n_redeems", 0))
    print(
        f"[redeem-once] ledger cash={cash_before} starting_cash={sc_before} "
        f"realized_pnl={rp_before} n_redeems={n_redeems_before}"
    )

    # Expected anchors from the parent brief; abort if drifted.
    if sc_before != d("162.31") or cash_before != d("163.056958") or rp_before != d("0.746958"):
        print("[redeem-once] ABORT ledger anchors differ from expected; refusing to redeem")
        return 2

    shadow = {k: d(v) for k, v in (data.get("shadow_merged") or {}).items() if d(v) > 0}
    print(f"[redeem-once] shadow_merged_count={len(shadow)} total={sum(shadow.values())}")
    for k, v in shadow.items():
        print(f"[redeem-once] shadow {k} shares={v}")

    from config import cfg
    from execution import LiveExecutor
    from polymarket_arb_paper.markets import discover

    if cfg.dry_run:
        print("[redeem-once] ABORT: DRY_RUN=true on disk")
        return 3
    cfg.validate()

    ex = LiveExecutor(cfg, log_path=str(ROOT / "orders-redeem-once.jsonl"))
    sizes, cash0, marks = ex.fetch_account_snapshot()
    if sizes is None:
        print("[redeem-once] ABORT: official positions snapshot incomplete")
        return 4
    print(f"[redeem-once] official_cash_before={cash0}")
    print(f"[redeem-once] official_position_tokens={len(sizes)}")

    token_map = data.get("token_map") or {}
    settled = set(str(k) for k in (data.get("settled_keys") or []))
    results = []
    stop = False
    official_cash = cash0

    for key, credit in list(shadow.items()):
        if stop:
            break
        tm = token_map.get(key) or {}
        up_tok = str(tm.get("Up") or "")
        down_tok = str(tm.get("Down") or "")
        if not up_tok and not down_tok:
            results.append({"key": key, "status": "skip", "reason": "token_map missing"})
            print(f"[redeem-once] SKIP {key}: token_map missing")
            continue
        off_up = d(sizes.get(up_tok, 0)) if up_tok else d("0")
        off_down = d(sizes.get(down_tok, 0)) if down_tok else d("0")
        held = off_up + off_down
        up_mark = (marks or {}).get(up_tok) or {}
        down_mark = (marks or {}).get(down_tok) or {}
        print(
            f"[redeem-once] {key} credit={credit} official_up={off_up} official_down={off_down} "
            f"up_px={up_mark.get('price')} down_px={down_mark.get('price')}"
        )
        if held <= 0:
            results.append({
                "key": key, "status": "skip", "reason": "official_already_flat",
                "official_up": str(off_up), "official_down": str(off_down),
                "held": "0",
            })
            # Flat on exchange: clear shadow lag marker only (no cash change).
            shadow.pop(key, None)
            continue

        try:
            asset, tf, start = parse_key(key)
            market = discover(tf, start, asset=asset, include_clob=False)
            cid = str(market.condition_id or "")
            slug = str(market.slug or "")
            closed = bool(market.closed)
            accepting = bool(market.accepting_orders)
        except Exception as e:  # noqa: BLE001
            results.append({
                "key": key, "status": "skip",
                "reason": f"condition_lookup_failed:{type(e).__name__}",
                "held": str(held),
            })
            print(f"[redeem-once] SKIP {key}: condition lookup failed ({type(e).__name__})")
            continue

        if not cid:
            results.append({"key": key, "status": "skip", "reason": "missing_condition_id", "held": str(held)})
            print(f"[redeem-once] SKIP {key}: missing condition_id")
            continue
        if not closed or accepting:
            results.append({
                "key": key, "status": "skip",
                "reason": f"not_settled closed={closed} accepting={accepting}",
                "held": str(held), "slug": slug,
            })
            print(f"[redeem-once] SKIP {key}: not clearly settled")
            continue

        # Evidence that residual is loser-side / zero mark is helpful but not required
        # if the market is closed; redeem of a resolved condition is the official cleanup.
        print(f"[redeem-once] REDEEMING {key} slug={slug} held={held}")
        cash_before_tx = official_cash
        try:
            resp = ex.redeem_positions(
                condition_id=cid,
                metadata=f"shadow-loser redeem {key}",
            )
        except Exception as e:  # noqa: BLE001
            resp = {"ok": False, "error": f"{type(e).__name__}: {e}", "shares": None}

        ok_tx = bool(isinstance(resp, dict) and resp.get("ok"))
        err = str((resp or {}).get("error") or "") if isinstance(resp, dict) else "bad_response"
        if not ok_tx:
            results.append({
                "key": key, "status": "fail", "reason": err or "redeem_failed",
                "held": str(held), "slug": slug,
            })
            print(f"[redeem-once] FAIL {key}: {err or 'redeem_failed'}; stopping further redeems")
            stop = True
            break

        # Refresh snapshot to measure payout and residual.
        sizes2, cash2, marks2 = ex.fetch_account_snapshot()
        if sizes2 is None:
            results.append({
                "key": key, "status": "fail",
                "reason": "post_redeem_snapshot_incomplete",
                "held": str(held), "slug": slug,
            })
            print(f"[redeem-once] FAIL {key}: post-redeem snapshot incomplete; stopping")
            stop = True
            break
        sizes = sizes2
        marks = marks2 or marks
        if cash2 is not None:
            official_cash = cash2
        payout = None
        if cash_before_tx is not None and official_cash is not None:
            payout = d(official_cash) - d(cash_before_tx)
        rem_up = d(sizes.get(up_tok, 0)) if up_tok else d("0")
        rem_down = d(sizes.get(down_tok, 0)) if down_tok else d("0")

        # Clear shadow marker; do NOT change ledger cash/realized/starting_cash.
        # Do NOT bump n_redeems in a way that implies new P&L — leave ledger money fields alone.
        # Optionally keep n_redeems unchanged to avoid implying a newly booked redeem.
        shadow.pop(key, None)
        settled.add(key)

        data["shadow_merged"] = {k: str(v) for k, v in shadow.items() if v > 0}
        data["settled_keys"] = sorted(settled)
        # Money fields must remain untouched.
        assert d(data["ledger"]["cash"]) == cash_before
        assert d(data["ledger"]["starting_cash"]) == sc_before
        assert d(data["ledger"]["realized_pnl"]) == rp_before
        ok_id, id_msg = identity_ok(data["ledger"])
        if not ok_id:
            print(f"[redeem-once] ABORT identity broke after marker update: {id_msg}")
            return 5
        atomic_write_text(state_path, json.dumps(data, ensure_ascii=False, indent=2) + "\n")

        results.append({
            "key": key,
            "status": "ok",
            "slug": slug,
            "held_before": str(held),
            "official_up_before": str(off_up),
            "official_down_before": str(off_down),
            "official_up_after": str(rem_up),
            "official_down_after": str(rem_down),
            "payout": str(payout) if payout is not None else None,
            "official_cash_after": str(official_cash) if official_cash is not None else None,
        })
        print(
            f"[redeem-once] OK {key} slug={slug} held_before={held} "
            f"remain_up={rem_up} remain_down={rem_down} payout={payout} "
            f"official_cash={official_cash}"
        )

    # Final snapshot
    sizes_f, cash_f, _ = ex.fetch_account_snapshot()
    data = json.loads(state_path.read_text())
    led = data["ledger"]
    ok_id, id_msg = identity_ok(led)
    sm = data.get("shadow_merged") or {}
    sm_total = sum(d(v) for v in sm.values())

    # Count remaining holdings for the four keys (by token_map).
    remain_rows = []
    tm = data.get("token_map") or {}
    for key in [
        "bnb-15m:1796433300",
        "btc-15m:1796433300",
        "sol-15m:1796433300",
        "hype-15m:1796433300",
    ]:
        t = tm.get(key) or {}
        up = str(t.get("Up") or "")
        down = str(t.get("Down") or "")
        ou = d((sizes_f or {}).get(up, 0)) if sizes_f and up else d("0")
        od = d((sizes_f or {}).get(down, 0)) if sizes_f and down else d("0")
        remain_rows.append((key, ou, od))

    print("[redeem-once] ==== SUMMARY ====")
    print(f"[redeem-once] backup={bak}")
    print(f"[redeem-once] ledger_cash_before={cash_before} after={led['cash']}")
    print(f"[redeem-once] starting_cash={led['starting_cash']} realized_pnl={led['realized_pnl']}")
    print(f"[redeem-once] identity_ok={ok_id} {id_msg}")
    print(f"[redeem-once] official_cash_before={cash0} final_official_cash={cash_f}")
    print(f"[redeem-once] shadow_merged_remaining_total={sm_total} entries={sm}")
    if cash_f is not None:
        gap = d(led["cash"]) - d(cash_f)
        print(f"[redeem-once] cash_gap_ledger_minus_official={gap}")
    for key, ou, od in remain_rows:
        print(f"[redeem-once] remain {key} up={ou} down={od}")
    for r in results:
        print(f"[redeem-once] result {r}")
    assert_main_not_running()
    print("[redeem-once] main.py still not running")
    return 0 if not any(r.get("status") == "fail" for r in results) else 6


if __name__ == "__main__":
    raise SystemExit(main())
