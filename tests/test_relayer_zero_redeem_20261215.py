"""Offline tests for Relayer key wiring and the zero-price loser redeem script.

No network, no real account, no chain transaction.
"""
from __future__ import annotations

import importlib.util
import json
import sys
import types
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import execution  # noqa: E402

SDK_AUTH = ROOT.parent / "sdk" / "polymarket" / "auth.py"


def _load_script():
    spec = importlib.util.spec_from_file_location(
        "redeem_zero_price_losers_once", ROOT / "scripts" / "redeem_zero_price_losers_once.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class FakeRelayerApiKey:
    def __init__(self, *, key, address):
        if not address.startswith("0x") or len(address) != 42:
            raise ValueError("bad address")
        self.key = key
        self.address = address


@pytest.fixture
def fake_sdk(monkeypatch):
    calls = []

    class FakeSecureClient:
        @classmethod
        def create(cls, **kwargs):
            calls.append(kwargs)
            return SimpleNamespace(
                credentials=SimpleNamespace(key="k", secret="s", passphrase="p"),
                wallet_type="DEPOSIT",
            )

    mod = types.ModuleType("polymarket")
    mod.SecureClient = FakeSecureClient
    mod.RelayerApiKey = FakeRelayerApiKey
    monkeypatch.setitem(sys.modules, "polymarket", mod)
    return calls


CFG = SimpleNamespace(private_key="0x" + "1" * 64, funder_address="0x" + "2" * 40)
ADDR = "0x" + "a" * 40


def _mk(tmp_path, monkeypatch, key=None, addr=None):
    monkeypatch.delenv("RELAYER_API_KEY", raising=False)
    monkeypatch.delenv("RELAYER_API_KEY_ADDRESS", raising=False)
    if key is not None:
        monkeypatch.setenv("RELAYER_API_KEY", key)
    if addr is not None:
        monkeypatch.setenv("RELAYER_API_KEY_ADDRESS", addr)
    return execution.LiveExecutor(CFG, log_path=str(tmp_path / "o.jsonl"))


def test_both_set_attaches_relayer_key(tmp_path, monkeypatch, fake_sdk, capsys):
    ex = _mk(tmp_path, monkeypatch, "secret-relayer-key", ADDR)
    assert len(fake_sdk) == 1
    ak = fake_sdk[0]["api_key"]
    assert isinstance(ak, FakeRelayerApiKey) and ak.key == "secret-relayer-key" and ak.address == ADDR
    assert fake_sdk[0]["private_key"] == CFG.private_key
    assert fake_sdk[0]["wallet"] == CFG.funder_address
    assert ex.relayer_key_attached is True
    out = capsys.readouterr().out
    assert "secret-relayer-key" not in out and ADDR not in out


@pytest.mark.parametrize("key,addr", [(None, None), ("k", None), (None, ADDR), ("k", "  "), ("", ADDR)])
def test_missing_one_keeps_original_create(tmp_path, monkeypatch, fake_sdk, key, addr):
    ex = _mk(tmp_path, monkeypatch, key, addr)
    assert "api_key" not in fake_sdk[0]
    assert ex.relayer_key_attached is False


def test_invalid_address_falls_back_without_failing_start(tmp_path, monkeypatch, fake_sdk):
    ex = _mk(tmp_path, monkeypatch, "k", "not-an-address")
    assert "api_key" not in fake_sdk[0]
    assert ex.relayer_key_attached is False


@pytest.mark.skipif(not SDK_AUTH.exists(), reason="SDK copy not present")
def test_real_sdk_relayer_api_key_signature():
    src = SDK_AUTH.read_text()
    assert "class RelayerApiKey" in src
    assert "def __init__(self, *, key: str, address: str)" in src


# ---------------- selection ----------------

def row(tok, cid, size="5", price="0", value="0", redeemable=True, slug="s", outcome="Up"):
    return {"asset_id": tok, "condition_id": cid, "current_size": Decimal(size),
            "current_price": None if price is None else Decimal(price),
            "current_value": None if value is None else Decimal(value),
            "redeemable": redeemable, "slug": slug, "outcome": outcome}


def test_selection_rules():
    s = _load_script()
    rows = [
        row("t1", "c_loser"),                                   # zero loser -> candidate
        row("t2", "c_winner", price="1", value="5"),            # winner -> ignored
        row("t3", "c_open", price="0.4", value="2", redeemable=False),  # unsettled -> ignored
        row("t4", "c_mixed"),                                   # loser ...
        row("t5", "c_mixed", price="1", value="3", outcome="Down"),  # ... with winner held -> skip
        row("t6", "c_unredeemable", redeemable=False),          # price 0 but not redeemable -> not candidate
        row("t7", "c_noprice", price=None),                     # unknown price -> not candidate
        row("t8", "c_novalue", value=None),                     # unknown value -> not candidate
        row("t9", "c_dust", size="0"),                          # nothing held -> ignored
        row("t10", "", slug="nocid"),                           # no condition id -> skipped
    ]
    cands, skipped = s.select_zero_loser_conditions(s.normalize_positions(rows))
    assert [c["condition_id"] for c in cands] == ["c_loser"]
    reasons = sorted(x["reason"] for x in skipped)
    assert reasons == ["missing_condition_id", "same condition holds a side that is not a settled zero-price loser"]


# ---------------- run ----------------

class FakeLock:
    def __init__(self, ok=True):
        self.ok = ok
        self.released = False

    def acquire(self):
        return self.ok

    def release(self):
        self.released = True


class FakePaginator(list):
    pass


class FakeClient:
    def __init__(self, positions, cash=Decimal("100")):
        self.positions = positions
        self.cash = cash
        self.list_calls = 0

    def list_positions(self):
        self.list_calls += 1
        return FakePaginator(self.positions)

    def get_balance_allowance(self, asset_type):
        return SimpleNamespace(balance=str(int(self.cash * 10**6)))


class FakeExec:
    def __init__(self, client, fail=False, payout=Decimal("0")):
        self.client = client
        self.redeemed = []
        self.fail = fail
        self.payout = payout
        self.relayer_key_attached = True

    def redeem_positions(self, *, condition_id, metadata=None):
        self.redeemed.append(condition_id)
        if self.fail:
            return {"ok": False, "error": "boom"}
        self.client.positions = [p for p in self.client.positions if p["condition_id"] != condition_id]
        self.client.cash += self.payout
        return {"ok": True}


def _state(tmp_path):
    p = tmp_path / "arb_state.json"
    p.write_text(json.dumps({
        "ledger": {"cash": "527.6", "starting_cash": "527.35", "realized_pnl": "0.25", "n_redeems": 3},
        "unknown_submissions": {"sol-5m:1": {"kind": "first_leg"}},
        "shadow_merged": {},
        "token_map": {"sol-5m:1": {"Up": "t1", "Down": "t1d"}},
    }))
    return p


@pytest.fixture
def live_cfg(monkeypatch):
    import config
    monkeypatch.setattr(config.cfg, "dry_run", False)


def test_refuses_when_instance_running(tmp_path, live_cfg):
    s = _load_script()
    ex = FakeExec(FakeClient([row("t1", "c1")]))
    rc = s.run(["--execute"], executor_factory=lambda: ex, state_path=_state(tmp_path), lock=FakeLock(False))
    assert rc == 8 and ex.redeemed == []


def test_default_is_list_only(tmp_path, live_cfg, capsys):
    s = _load_script()
    st = _state(tmp_path)
    before = st.read_bytes()
    ex = FakeExec(FakeClient([row("t1", "c1"), row("t2", "c2", price="1", value="5")]))
    lk = FakeLock()
    rc = s.run([], executor_factory=lambda: ex, state_path=st, lock=lk)
    assert rc == 0 and ex.redeemed == [] and lk.released
    assert st.read_bytes() == before
    out = capsys.readouterr().out
    assert "candidates=1" in out and "sol-5m:1" in out
    assert "t1" not in out.replace("sol-5m:1", "")


def test_execute_redeems_only_zero_losers_without_touching_state(tmp_path, live_cfg):
    s = _load_script()
    st = _state(tmp_path)
    before = st.read_bytes()
    client = FakeClient([
        row("t1", "c1"),
        row("t2", "c2", price="1", value="5"),
        row("t4", "c3"), row("t5", "c3", price="1", value="2"),
        row("t6", "c4", redeemable=False),
    ])
    ex = FakeExec(client)
    rc = s.run(["--execute"], executor_factory=lambda: ex, state_path=st, lock=FakeLock())
    assert rc == 0
    assert ex.redeemed == ["c1"]
    assert st.read_bytes() == before  # ledger, realized pnl, unknown untouched


def test_execute_stops_on_failure(tmp_path, live_cfg):
    s = _load_script()
    ex = FakeExec(FakeClient([row("t1", "c1"), row("t2", "c2")]), fail=True)
    rc = s.run(["--execute"], executor_factory=lambda: ex, state_path=_state(tmp_path), lock=FakeLock())
    assert rc == 6 and ex.redeemed == ["c1"]


def test_execute_stops_if_payout_nonzero(tmp_path, live_cfg):
    s = _load_script()
    ex = FakeExec(FakeClient([row("t1", "c1"), row("t2", "c2")]), payout=Decimal("1"))
    rc = s.run(["--execute"], executor_factory=lambda: ex, state_path=_state(tmp_path), lock=FakeLock())
    assert rc == 5 and ex.redeemed == ["c1"]


def test_execute_refuses_without_relayer_key(tmp_path, live_cfg):
    s = _load_script()
    ex = FakeExec(FakeClient([row("t1", "c1")]))
    ex.relayer_key_attached = False
    rc = s.run(["--execute"], executor_factory=lambda: ex, state_path=_state(tmp_path), lock=FakeLock())
    assert rc == 3 and ex.redeemed == []


def test_main_does_not_auto_redeem():
    src = (ROOT / "main.py").read_text()
    assert "redeem_zero_price_losers_once" not in src
