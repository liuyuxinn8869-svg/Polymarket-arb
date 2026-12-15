#!/usr/bin/env python3
"""One-shot: redeem exchange positions that are settled losers (price 0, redeemable).

Unlike scripts/redeem_shadow_losers_once.py, candidates come from the official
position list on the exchange, not from shadow_merged.

Safety:
* Does NOT start main.py. Refuses to run while main.py (or another instance)
  holds this directory's instance lock, and holds that lock itself meanwhile.
* Default is a dry listing. Nothing is redeemed unless --execute is given.
* Only redeems a condition when EVERY still-held outcome of that condition is
  redeemable, current price == 0 and current value == 0, and no other held
  outcome of the same condition has value / non-zero price / is not redeemable.
  Redeeming a condition redeems all outcomes held, so a condition with a
  valuable or unsettled side is skipped.
* Never writes arb_state.json / risk_state.json / ledgers. Loser redeems pay 0,
  so no cash or realized PnL is booked. unknown_submissions locks are neither
  read as a gate nor cleared.
* Does not print keys, addresses, token ids or order ids.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from decimal import Decimal, InvalidOperation
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))

TAG = "[redeem-zero]"


def _dec(x):
    if x is None or x == "":
        return None
    try:
        return Decimal(str(x))
    except (InvalidOperation, ValueError):
        return None


def normalize_positions(items) -> list[dict]:
    from execution import open_order_as_dict

    rows = []
    for p in items or []:
        row = open_order_as_dict(p) or {}
        rows.append({
            "token": str(row.get("asset_id") or row.get("assetId") or row.get("token_id") or row.get("tokenId") or ""),
            "condition_id": str(row.get("condition_id") or row.get("conditionId") or ""),
            "size": _dec(row.get("current_size", row.get("currentSize", row.get("size")))),
            "price": _dec(row.get("current_price", row.get("currentPrice", row.get("price")))),
            "value": _dec(row.get("current_value", row.get("currentValue", row.get("value")))),
            "redeemable": row.get("redeemable"),
            "slug": str(row.get("slug") or ""),
            "outcome": str(row.get("outcome") or ""),
        })
    return rows


def _is_zero_loser(r: dict) -> bool:
    return (
        r["redeemable"] is True
        and r["price"] is not None and r["price"] == 0
        and r["value"] is not None and r["value"] == 0
    )


def select_zero_loser_conditions(rows: list[dict]) -> tuple[list[dict], list[dict]]:
    """Return (candidates, skipped). Each candidate is one condition_id."""
    by_cond: dict[str, list[dict]] = {}
    skipped: list[dict] = []
    for r in rows:
        if r["size"] is None or r["size"] <= 0:
            continue
        if not r["condition_id"]:
            if _is_zero_loser(r):
                skipped.append({"slug": r["slug"], "reason": "missing_condition_id"})
            continue
        by_cond.setdefault(r["condition_id"], []).append(r)

    candidates = []
    for cid, held in by_cond.items():
        losers = [r for r in held if _is_zero_loser(r)]
        if not losers:
            continue
        others = [r for r in held if not _is_zero_loser(r)]
        label = losers[0]["slug"] or "(no slug)"
        if others:
            skipped.append({
                "slug": label,
                "reason": "same condition holds a side that is not a settled zero-price loser",
                "other_sides": [
                    {"outcome": o["outcome"], "price": str(o["price"]), "value": str(o["value"]),
                     "redeemable": o["redeemable"]}
                    for o in others
                ],
            })
            continue
        candidates.append({
            "condition_id": cid,
            "slug": label,
            "tokens": [r["token"] for r in losers],
            "outcomes": [r["outcome"] for r in losers],
            "shares": str(sum((r["size"] for r in losers), Decimal("0"))),
        })
    return candidates, skipped


def fetch_positions(client):
    from execution import collect_paginated_items

    try:
        items, complete = collect_paginated_items(client.list_positions())
    except Exception:  # noqa: BLE001
        return None
    if items is None or not complete:
        return None
    return normalize_positions(items)


def official_cash(client):
    try:
        bal = client.get_balance_allowance(asset_type="COLLATERAL")
        raw = getattr(bal, "balance", None)
        if raw is None and isinstance(bal, dict):
            raw = bal.get("balance")
        return Decimal(str(raw)) / Decimal(10**6) if raw is not None else None
    except Exception:  # noqa: BLE001
        return None


def ledger_fingerprint(state_path: Path):
    try:
        data = json.loads(state_path.read_text())
    except Exception:  # noqa: BLE001
        return None
    led = data.get("ledger") or {}
    return {
        "cash": led.get("cash"),
        "starting_cash": led.get("starting_cash"),
        "realized_pnl": led.get("realized_pnl"),
        "n_redeems": led.get("n_redeems"),
        "unknown_count": len(data.get("unknown_submissions") or {}),
        "shadow_merged_count": len(data.get("shadow_merged") or {}),
    }


def token_to_key(state_path: Path) -> dict[str, str]:
    try:
        data = json.loads(state_path.read_text())
    except Exception:  # noqa: BLE001
        return {}
    out = {}
    for key, tm in (data.get("token_map") or {}).items():
        for side in ("Up", "Down"):
            tok = str((tm or {}).get(side) or "")
            if tok:
                out[tok] = key
    return out


def run(argv=None, *, executor_factory=None, state_path: Path | None = None, lock=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--execute", action="store_true",
                    help="actually redeem; without it only lists candidates")
    ap.add_argument("--limit", type=int, default=0, help="max conditions to redeem (0 = all)")
    args = ap.parse_args(argv)

    from instance_lock import InstanceLock

    lk = lock if lock is not None else InstanceLock(ROOT / ".instance.lock")
    if not lk.acquire():
        print(f"{TAG} ABORT: instance lock held (main.py or another instance running)")
        return 8
    try:
        return _run_locked(args, executor_factory=executor_factory, state_path=state_path)
    finally:
        lk.release()


def _run_locked(args, *, executor_factory, state_path) -> int:
    if state_path is None:
        from run_paths import AmbiguousLiveStateError, state_paths
        try:
            state_path = state_paths(False, ROOT).arb_state
        except AmbiguousLiveStateError as e:
            print(f"{TAG} ABORT: {e}")
            return 7
    state_path = Path(state_path)
    before = ledger_fingerprint(state_path)
    print(f"{TAG} mode={'EXECUTE' if args.execute else 'LIST-ONLY (dry)'} ledger_before={before}")
    keymap = token_to_key(state_path)

    from config import cfg
    if cfg.dry_run:
        print(f"{TAG} ABORT: DRY_RUN=true on disk")
        return 3

    if executor_factory is None:
        from execution import LiveExecutor
        executor_factory = lambda: LiveExecutor(cfg, log_path=str(ROOT / "orders-redeem-zero.jsonl"))
    ex = executor_factory()
    client = ex.client

    if args.execute and getattr(ex, "relayer_key_attached", None) is False:
        print(f"{TAG} ABORT: Relayer key not attached to client; gasless redeem would be refused")
        return 3

    rows = fetch_positions(client)
    if rows is None:
        print(f"{TAG} ABORT: official positions snapshot incomplete")
        return 4
    cash0 = official_cash(client)
    held = [r for r in rows if r["size"] is not None and r["size"] > 0]
    zero_rows = [r for r in held if r["price"] is not None and r["price"] == 0]
    print(f"{TAG} official held positions={len(held)} price0={len(zero_rows)} official_cash={cash0}")

    candidates, skipped = select_zero_loser_conditions(rows)
    for c in candidates:
        keys = sorted({keymap[t] for t in c["tokens"] if t in keymap})
        print(f"{TAG} candidate slug={c['slug']} keys={keys} outcomes={c['outcomes']} shares={c['shares']}")
    for s in skipped:
        print(f"{TAG} skipped {s}")
    print(f"{TAG} candidates={len(candidates)} skipped={len(skipped)}")

    if not args.execute:
        print(f"{TAG} list-only: nothing redeemed. Re-run with --execute to redeem.")
        return 0

    todo = candidates[: args.limit] if args.limit and args.limit > 0 else candidates
    ok_n = fail_n = 0
    rc = 0
    for c in todo:
        # Re-check right before sending: the condition must still qualify.
        fresh = fetch_positions(client)
        if fresh is None:
            print(f"{TAG} ABORT: snapshot incomplete before redeem; stopping")
            rc = 4
            break
        still, _ = select_zero_loser_conditions(fresh)
        if c["condition_id"] not in {x["condition_id"] for x in still}:
            print(f"{TAG} skip slug={c['slug']}: no longer a zero-price redeemable loser")
            continue
        cash_before = official_cash(client)
        try:
            resp = ex.redeem_positions(condition_id=c["condition_id"],
                                       metadata=f"zero-price loser redeem {c['slug']}")
        except Exception as e:  # noqa: BLE001
            resp = {"ok": False, "error": f"{type(e).__name__}: {e}"}
        if not (isinstance(resp, dict) and resp.get("ok")):
            err = (resp or {}).get("error") if isinstance(resp, dict) else "bad_response"
            print(f"{TAG} FAIL slug={c['slug']}: {err}; stopping further redeems")
            fail_n += 1
            rc = 6
            break
        after = fetch_positions(client)
        remaining = None
        if after is not None:
            remaining = sum((r["size"] for r in after
                             if r["token"] in set(c["tokens"]) and r["size"] is not None), Decimal("0"))
        cash_after = official_cash(client)
        payout = (cash_after - cash_before) if (cash_after is not None and cash_before is not None) else None
        ok_n += 1
        print(f"{TAG} OK slug={c['slug']} remaining_shares={remaining} official_payout={payout}")
        if payout is not None and payout != 0:
            print(f"{TAG} WARNING: official cash changed by {payout}; stopping for review")
            rc = 5
            break

    after_fp = ledger_fingerprint(state_path)
    print(f"{TAG} ==== SUMMARY ====")
    print(f"{TAG} redeemed_ok={ok_n} failed={fail_n} candidates={len(candidates)}")
    print(f"{TAG} official_cash_before={cash0} after={official_cash(client)}")
    print(f"{TAG} ledger_before={before}")
    print(f"{TAG} ledger_after={after_fp} (state file not written by this script)")
    if before != after_fp:
        print(f"{TAG} NOTE: ledger/unknown changed during run by something else")
    return rc


if __name__ == "__main__":
    raise SystemExit(run())
