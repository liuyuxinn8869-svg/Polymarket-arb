"""Automatic handling of stuck no-id chain-op unknown records (2026-12-14)."""
from __future__ import annotations

import asyncio
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest

import config as config_mod
from state_io import uninstall_async_print
import main as main_mod
from arb_strategy import ArbStrategy
from execution import LiveExecutor, chain_submit_refusal_not_sent
from polymarket_arb_paper.fees import d


@pytest.fixture(autouse=True)
def _restore_print():
    yield
    uninstall_async_print()


def _cfg(**kw):
    base = dict(dry_run=False, starting_cash=100, size_fraction=0.03)
    base.update(kw)
    return SimpleNamespace(**base)


def _strat(tmp_path):
    return ArbStrategy(_cfg(), state_path=str(Path(tmp_path) / "arb_state.json"))


class UserInputError(Exception):
    pass


class _Client:
    def __init__(self, exc):
        self.exc = exc

    def merge_positions(self, **kw):
        raise self.exc

    def redeem_positions(self, **kw):
        raise self.exc


def _executor(exc):
    ex = LiveExecutor.__new__(LiveExecutor)
    ex.client = _Client(exc)
    return ex


KEY_ERR = ("Gasless transactions require a Builder API Key or Relayer API Key. "
           "Pass api_key= when constructing the client.")


def test_builder_key_refusal_is_not_sent():
    out = _executor(UserInputError(KEY_ERR)).submit_position_tx(
        "merge", condition_id="0xc", shares="5")
    assert out["submitted"] is False
    assert out.get("not_sent") is True
    out = _executor(UserInputError(KEY_ERR)).submit_position_tx("redeem", condition_id="0xc")
    assert out.get("not_sent") is True


def test_handshake_timeout_stays_unknown():
    out = _executor(Exception("_ssl.c:983: The handshake operation timed out")).submit_position_tx(
        "merge", condition_id="0xc", shares="5")
    assert out["submitted"] is False
    assert not out.get("not_sent")


def test_same_text_without_user_input_error_is_not_proof():
    assert chain_submit_refusal_not_sent(RuntimeError(KEY_ERR)) is False
    assert chain_submit_refusal_not_sent(UserInputError("something else")) is False


def _setup(tmp_path, *, op="merge", status="unknown", tid=None, thash=None, error="timeout",
           up="5.597161", down="5.538400", real_up="0", real_down="5.5384"):
    s = _strat(tmp_path)
    key = "doge-15m:1797255000"
    s.state.token_map[key] = {"Up": "tok-up", "Down": "tok-down", "condition_id": "0xc"}
    s.ledger.grant_shares(key, "Up", d(up), d("1"))
    s.ledger.grant_shares(key, "Down", d(down), d("1"))
    s._chain_ops[f"{op}:{key}"] = {
        "op": op, "market_key": key, "status": status, "booked": False,
        "transaction_id": tid, "transaction_hash": thash, "error": error,
    }
    s._have_exchange_snapshot = True
    s._exchange_sizes = {"tok-up": d(real_up), "tok-down": d(real_down)}
    return s, key


def test_redeem_pattern_credits_ledger_winner_and_clears_lock(tmp_path):
    s, key = _setup(tmp_path)
    cash0 = s.ledger.cash
    msgs = s.resolve_stuck_chain_unknowns(resolutions={key: ("1", "0")}, now_ts=10**10)
    assert f"merge:{key}" not in s._chain_ops
    assert s.ledger.cash == cash0 + d("5.597161")
    pos = s.ledger.positions.get(key)
    assert pos is None or pos.is_flat()
    assert msgs


def test_sol_pattern_down_winner(tmp_path):
    s, key = _setup(tmp_path, up="6.789400", down="6.461465", real_up="6.7894", real_down="0")
    cash0 = s.ledger.cash
    s.resolve_stuck_chain_unknowns(resolutions={key: ("0", "1")}, now_ts=10**10)
    assert f"merge:{key}" not in s._chain_ops
    assert s.ledger.cash == cash0 + d("6.461465")


def test_both_sides_held_keeps_lock(tmp_path):
    s, key = _setup(tmp_path, real_up="5.597161", real_down="5.5384")
    cash0 = s.ledger.cash
    s.resolve_stuck_chain_unknowns(resolutions={key: ("1", "0")}, now_ts=10**10)
    assert s._chain_ops[f"merge:{key}"]["status"] == "unknown"
    assert s.ledger.cash == cash0


def test_both_sides_gone_keeps_lock(tmp_path):
    s, key = _setup(tmp_path, real_up="0", real_down="0")
    s.resolve_stuck_chain_unknowns(resolutions={key: ("1", "0")}, now_ts=10**10)
    assert s._chain_ops[f"merge:{key}"]["status"] == "unknown"


def test_no_official_result_keeps_lock(tmp_path):
    s, key = _setup(tmp_path)
    s.resolve_stuck_chain_unknowns(resolutions={key: ("0.6", "0.4")}, now_ts=10**10)
    assert s._chain_ops[f"merge:{key}"]["status"] == "unknown"


def test_record_with_tx_ref_is_query_only(tmp_path):
    s, key = _setup(tmp_path, tid="abc")
    cash0 = s.ledger.cash
    s.resolve_stuck_chain_unknowns(resolutions={key: ("1", "0")}, now_ts=10**10)
    assert s._chain_ops[f"merge:{key}"]["status"] == "unknown"
    assert s.ledger.cash == cash0
    s2, key2 = _setup(tmp_path, thash="0xabc", error=KEY_ERR)
    s2.resolve_stuck_chain_unknowns(resolutions={key2: ("1", "0")}, now_ts=10**10)
    assert s2._chain_ops[f"merge:{key2}"]["status"] == "unknown"


def test_stored_local_refusal_unknown_becomes_failed_before_result(tmp_path):
    s, key = _setup(tmp_path, error=KEY_ERR)
    s.resolve_stuck_chain_unknowns(resolutions={}, now_ts=10**10)
    assert s._chain_ops[f"merge:{key}"]["status"] == "failed"


def test_local_refusal_with_redeem_pattern_is_booked(tmp_path):
    s, key = _setup(tmp_path, error=KEY_ERR)
    cash0 = s.ledger.cash
    s.resolve_stuck_chain_unknowns(resolutions={key: ("1", "0")}, now_ts=10**10)
    assert f"merge:{key}" not in s._chain_ops
    assert s.ledger.cash == cash0 + d("5.597161")


def test_redeem_unknown_without_ledger_winner_does_not_invent_cash(tmp_path):
    s, key = _setup(tmp_path, op="redeem", up="0", down="5.538400")
    cash0 = s.ledger.cash
    s.resolve_stuck_chain_unknowns(resolutions={key: ("1", "0")}, now_ts=10**10)
    assert f"redeem:{key}" not in s._chain_ops
    assert s.ledger.cash == cash0
    pos = s.ledger.positions.get(key)
    assert pos is None or pos.is_flat()


def test_redeem_unknown_winner_still_held_keeps_lock(tmp_path):
    s, key = _setup(tmp_path, op="redeem", real_up="5.597161", real_down="5.5384")
    s.resolve_stuck_chain_unknowns(resolutions={key: ("1", "0")}, now_ts=10**10)
    assert s._chain_ops[f"redeem:{key}"]["status"] == "unknown"


def test_resolved_market_never_merges_again(tmp_path):
    s, key = _setup(tmp_path, status="failed", real_up="5.597161")
    calls = []

    class Ops:
        def merge_positions(self, **kw):
            calls.append(kw)
            return {"ok": True}

        def submit_position_tx(self, *a, **kw):
            calls.append(kw)
            return {"submitted": True}

    s.bind_position_ops(Ops())
    s.note_official_resolutions({key: ("1", "0")})
    s.merge_paired_inventory(key)
    assert calls == []


def test_reconcile_uses_leftover_resolution_and_resolves_unknown(tmp_path):
    s, key = _setup(tmp_path)
    cash0 = s.ledger.cash
    s.reconcile_with_exchange({"tok-up": 0, "tok-down": 5.5384}, None,
                              now_ts=10**10, resolutions={key: ("1", "0")})
    assert f"merge:{key}" not in s._chain_ops
    assert s.ledger.cash == cash0 + d("5.597161")


def test_main_fetches_leftover_market_resolution(monkeypatch, tmp_path):
    monkeypatch.setattr(config_mod.cfg, "dry_run", True)
    rt = main_mod.Runtime(run_root=Path(tempfile.mkdtemp()))
    key = "doge-15m:1797255000"
    rt.markets = {}
    rt.strategy.ledger.grant_shares(key, "Up", d("1"), d("0.5"))
    fetched = []

    def fake_refresh(k):
        fetched.append(k)
        return SimpleNamespace(outcome_prices=["1", "0"], outcomes=["Up", "Down"])

    monkeypatch.setattr(main_mod, "refresh_resolution_for_key", fake_refresh)
    resolutions = {}
    asyncio.run(rt._add_leftover_resolutions(resolutions))
    assert fetched == [key]
    assert resolutions[key] == ("1", "0")
    assert rt.strategy.market_officially_resolved(key) is False  # noted by reconcile later
