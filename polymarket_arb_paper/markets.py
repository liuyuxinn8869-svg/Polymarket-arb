"""Discover official 5m/15m prediction markets via Gamma tag catalogs and keyset.

The live series list is not hard-coded. Official Gamma tags
`5m` (label 5M) and `15m` (label 15M) are queried with an end-date window
covering the current (and, near rollover, next) interval. Event slugs of the
form `{asset}-updown-{tf}-{window_start}` are then resolved through
`/events/keyset` for token ids and the per-market `feeSchedule`.
"""

from __future__ import annotations

import json
import logging
import re
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from urllib.parse import urlencode

from .fees import d
from .http import get_json
from .timeutil import fmt, from_unix, iso, now

log = logging.getLogger("arb.markets")

GAMMA_EVENTS = "https://gamma-api.polymarket.com/events"
GAMMA_KEYSET = "https://gamma-api.polymarket.com/events/keyset"
CLOB_MARKET = "https://clob.polymarket.com/markets"
CLOB_FEE_RATE = "https://clob.polymarket.com/fee-rate"

# Official Gamma tag slugs. Labels are "5M" and "15M".
TAG_BY_TF = {
    "5m": "5m",
    "15m": "15m",
}

TIMEFRAMES = {
    "5m": 300,
    "15m": 900,
}

SLUG_RE = re.compile(r"^([a-z0-9]+)-updown-(5m|15m)-(\d+)$")
ROLLOVER_PREFETCH_SEC = 30


def window_start(tf: str, ts: int | None = None) -> int:
    dur = TIMEFRAMES[tf]
    if ts is None:
        ts = int(time.time())
    return (int(ts) // dur) * dur


def slug_for(tf: str, start: int | None = None, asset: str = "btc") -> str:
    """Build the official Up/Down slug for one asset and window."""
    if tf not in TIMEFRAMES:
        raise ValueError(f"unsupported timeframe: {tf}")
    return f"{asset}-updown-{tf}-{window_start(tf, start)}"


def parse_updown_slug(slug: str) -> tuple[str, str, int] | None:
    """Return (asset, tf, start_unix) or None if the slug is not an official up/down window."""
    m = SLUG_RE.match(slug or "")
    if not m:
        return None
    return m.group(1), m.group(2), int(m.group(3))


KEY_RE = re.compile(r"^([a-z0-9]+)-(5m|15m):(\d+)$")


def parse_market_key(key: str) -> tuple[str, str, int] | None:
    """Return (asset, tf, start_unix) from a ledger key like ``hype-15m:1795920300``."""
    m = KEY_RE.match(key or "")
    if not m:
        return None
    return m.group(1), m.group(2), int(m.group(3))


def _iso_utc(ts: int) -> str:
    return datetime.fromtimestamp(int(ts), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_maybe_json(value: Any) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value
    return value


@dataclass
class Series:
    asset: str
    tf: str
    slug_prefix: str
    tag_slug: str
    sample_slug: str | None = None
    sample_title: str | None = None

    def as_record(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class Market:
    tf: str
    asset: str
    slug: str
    title: str
    condition_id: str
    event_id: str | None
    market_id: str | None
    start_unix: int
    end_unix: int
    start_shanghai: str
    end_shanghai: str
    up_token: str
    down_token: str
    fees_enabled: bool | None
    fee_type: str | None
    fee_rate: Decimal
    fee_exponent: Decimal
    taker_only: bool | None
    rebate_rate: Decimal | None
    taker_base_fee: int | None
    maker_base_fee: int | None
    clob_base_fee: int | None
    min_order_size: Decimal
    tick_size: Decimal
    accepting_orders: bool | None
    active: bool | None
    closed: bool | None
    outcome_prices: list[str] | None = None
    outcomes: list[str] | None = None
    complement_ok: bool = True
    fee_schedule_missing: bool = False
    skip_reason: str | None = None
    fetched_at: str = ""
    sources: list[dict] = field(default_factory=list)

    def key(self) -> str:
        # Bitcoin keys stay `btc-5m:{start}` / `btc-15m:{start}` so existing ledgers match.
        return f"{self.asset}-{self.tf}:{self.start_unix}"

    def series_key(self) -> str:
        return f"{self.asset}-updown-{self.tf}"

    def as_record(self) -> dict[str, Any]:
        rec = asdict(self)
        for k, v in list(rec.items()):
            if isinstance(v, Decimal):
                rec[k] = str(v)
        return rec


def _first_event(payload: Any) -> dict:
    if isinstance(payload, dict) and payload.get("events"):
        ev = payload["events"][0]
        if isinstance(ev, dict):
            return ev
    if isinstance(payload, list):
        if not payload:
            raise RuntimeError("Gamma event not found (empty list)")
        ev = payload[0]
        if isinstance(ev, dict):
            return ev
        raise RuntimeError(f"unexpected Gamma payload for event: list of {type(ev).__name__}")
    raise RuntimeError(f"unexpected Gamma payload for event: {type(payload)}")


def fetch_event(slug: str) -> tuple[dict, dict]:
    """Fetch one event by slug, including closed/resolved official windows.

    Gamma's keyset query without ``closed=true`` can return an empty list after
    the window has settled. Retry with ``closed=true``, then the events list.
    """
    queries = [
        (GAMMA_KEYSET, {"slug": slug}),
        (GAMMA_KEYSET, {"slug": slug, "closed": "true"}),
        (GAMMA_EVENTS, {"slug": slug, "closed": "true"}),
    ]
    last_err: Exception | None = None
    for base, params in queries:
        url = f"{base}?{urlencode(params)}"
        payload, meta = get_json(url)
        if params.get("closed") == "true":
            meta = {**meta, "closed_query": True}
        if base == GAMMA_EVENTS:
            meta = {**meta, "events_endpoint": True}
        try:
            return _first_event(payload), meta
        except RuntimeError as e:
            last_err = e
            continue
    assert last_err is not None
    raise last_err


def fetch_clob_fee_rate(token_id: str) -> tuple[int | None, dict]:
    url = f"{CLOB_FEE_RATE}?token_id={token_id}"
    payload, meta = get_json(url)
    base = payload.get("base_fee") if isinstance(payload, dict) else None
    return (int(base) if base is not None else None), meta


def fetch_clob_market(condition_id: str) -> tuple[dict, dict]:
    url = f"{CLOB_MARKET}/{condition_id}"
    return get_json(url)


def list_tag_events(tf: str, now_ts: int, include_next: bool = True) -> tuple[list[dict], dict]:
    """List official tag events whose end is in the current (and optional next) window."""
    if tf not in TIMEFRAMES:
        raise ValueError(f"unsupported timeframe: {tf}")
    dur = TIMEFRAMES[tf]
    current_start = window_start(tf, now_ts)
    current_end = current_start + dur
    remaining = current_end - now_ts
    want_next = include_next or remaining <= ROLLOVER_PREFETCH_SEC
    end_max = (current_end + dur if want_next else current_end) + 5
    params = {
        "tag_slug": TAG_BY_TF[tf],
        "active": "true",
        "closed": "false",
        "limit": "50",
        "offset": "0",
        "end_date_min": _iso_utc(now_ts),
        "end_date_max": _iso_utc(end_max),
    }
    url = f"{GAMMA_EVENTS}?{urlencode(params)}"
    payload, meta = get_json(url)
    if not isinstance(payload, list):
        raise RuntimeError(f"unexpected Gamma events payload for tag {tf}: {type(payload)}")
    # Paginate if the official catalog ever exceeds one page in this short window.
    events = list(payload)
    page_size = 50
    offset = page_size
    while len(payload) == page_size and offset <= 500:
        params["offset"] = str(offset)
        url = f"{GAMMA_EVENTS}?{urlencode(params)}"
        payload, more_meta = get_json(url)
        meta = {**meta, "pages": (meta.get("pages") or 1) + 1, "last_page": more_meta}
        if not isinstance(payload, list) or not payload:
            break
        events.extend(payload)
        if len(payload) < page_size:
            break
        offset += page_size
    meta["n_events"] = len(events)
    meta["tag_slug"] = TAG_BY_TF[tf]
    meta["end_date_min"] = params["end_date_min"]
    meta["end_date_max"] = params["end_date_max"]
    return events, meta


def list_live_series(now_ts: int | None = None) -> tuple[list[Series], list[dict], list[dict]]:
    """Enumerate official 5m/15m series from Gamma tags. Does not invent slugs.

    Returns (series, unmatched_events, source_meta).
    """
    if now_ts is None:
        now_ts = int(time.time())
    found: dict[tuple[str, str], Series] = {}
    unmatched: list[dict] = []
    sources: list[dict] = []
    for tf in TIMEFRAMES:
        events, meta = list_tag_events(tf, now_ts, include_next=True)
        sources.append({"name": "gamma_events_tag", "tf": tf, **meta})
        for ev in events:
            slug = ev.get("slug") or ""
            parsed = parse_updown_slug(slug)
            if not parsed:
                unmatched.append(
                    {
                        "tf": tf,
                        "slug": slug,
                        "title": ev.get("title"),
                        "endDate": ev.get("endDate"),
                        "note": "official 5m/15m tag event whose slug is not {asset}-updown-{tf}-{start}",
                    }
                )
                continue
            asset, slug_tf, _start = parsed
            if slug_tf != tf:
                unmatched.append(
                    {
                        "tf": tf,
                        "slug": slug,
                        "title": ev.get("title"),
                        "note": f"slug timeframe {slug_tf} did not match tag {tf}",
                    }
                )
                continue
            key = (asset, tf)
            if key not in found:
                found[key] = Series(
                    asset=asset,
                    tf=tf,
                    slug_prefix=f"{asset}-updown-{tf}",
                    tag_slug=TAG_BY_TF[tf],
                    sample_slug=slug,
                    sample_title=ev.get("title"),
                )
    series = sorted(found.values(), key=lambda s: (s.tf, s.asset))
    return series, unmatched, sources


def _fee_from_schedule(slug: str, raw: dict) -> tuple[Decimal, Decimal, bool, str | None]:
    """Read live feeSchedule. Never invent a category rate.

    If fees are disabled and no rate is published, book a zero rate.
    If fees look enabled but rate is missing, flag the gap and use 0 only so
    books can still be collected; paper fills must be skipped.
    """
    schedule = raw.get("feeSchedule") or {}
    fees_enabled = raw.get("feesEnabled")
    rate_raw = schedule.get("rate")
    exponent = d(schedule.get("exponent", 1))
    if rate_raw is not None:
        return d(rate_raw), exponent, False, None
    if fees_enabled is False:
        return Decimal("0"), exponent, False, f"fees disabled on {slug}; booking fee_rate=0 from live schedule absence"
    return (
        Decimal("0"),
        exponent,
        True,
        f"no live feeSchedule.rate on {slug}; refusing to invent a fee; books still collected, paper fills skipped",
    )


def discover(tf: str, start: int | None = None, asset: str = "btc", include_clob: bool = True) -> Market:
    start = window_start(tf, start)
    end = start + TIMEFRAMES[tf]
    slug = slug_for(tf, start, asset=asset)
    event, gamma_meta = fetch_event(slug)
    markets = event.get("markets") or []
    if not markets:
        raise RuntimeError(f"Gamma event {slug} has no markets")
    raw = markets[0]
    outcomes = _parse_maybe_json(raw.get("outcomes")) or []
    tokens = _parse_maybe_json(raw.get("clobTokenIds")) or []
    if len(tokens) != 2:
        raise RuntimeError(f"unexpected token count for {slug}: {outcomes} {tokens}")
    outcomes_list = [str(x) for x in outcomes] if outcomes else None
    complement_ok = list(outcomes) == ["Up", "Down"] and len(tokens) == 2
    skip_reason = None
    if not complement_ok:
        skip_reason = (
            f"outcomes {outcomes_list} are not the official Up/Down pair on {slug}; "
            "books still collected, paper complement fills skipped"
        )
        log.warning(skip_reason)
    fee_rate, fee_exponent, fee_missing, fee_note = _fee_from_schedule(slug, raw)
    if fee_note and not skip_reason:
        skip_reason = fee_note
        log.warning(fee_note)
    if fee_missing:
        complement_ok = False
    clob_base = None
    clob_fee_meta = None
    clob_mkt = None
    clob_mkt_meta = None
    if include_clob:
        try:
            clob_base, clob_fee_meta = fetch_clob_fee_rate(tokens[0])
        except Exception as e:  # noqa: BLE001
            clob_fee_meta = {"error": str(e)}
        try:
            clob_mkt, clob_mkt_meta = fetch_clob_market(raw["conditionId"])
        except Exception as e:  # noqa: BLE001
            clob_mkt_meta = {"error": str(e)}
    min_size = raw.get("orderMinSize")
    tick = raw.get("orderPriceMinTickSize")
    if clob_mkt:
        min_size = clob_mkt.get("minimum_order_size", min_size)
        tick = clob_mkt.get("minimum_tick_size", tick)
    fetched = now()
    sources = [{"name": "gamma_events_keyset", **gamma_meta}]
    if clob_fee_meta:
        sources.append({"name": "clob_fee_rate", **clob_fee_meta})
    if clob_mkt_meta:
        sources.append({"name": "clob_market", **clob_mkt_meta})
    return Market(
        tf=tf,
        asset=asset,
        slug=slug,
        title=event.get("title") or raw.get("question") or slug,
        condition_id=raw["conditionId"],
        event_id=str(event.get("id")) if event.get("id") is not None else None,
        market_id=str(raw.get("id")) if raw.get("id") is not None else None,
        start_unix=start,
        end_unix=end,
        start_shanghai=fmt(from_unix(start)),
        end_shanghai=fmt(from_unix(end)),
        up_token=str(tokens[0]),
        down_token=str(tokens[1]),
        fees_enabled=raw.get("feesEnabled"),
        fee_type=raw.get("feeType"),
        fee_rate=fee_rate,
        fee_exponent=fee_exponent,
        taker_only=(raw.get("feeSchedule") or {}).get("takerOnly"),
        rebate_rate=d((raw.get("feeSchedule") or {}).get("rebateRate"))
        if (raw.get("feeSchedule") or {}).get("rebateRate") is not None
        else None,
        taker_base_fee=raw.get("takerBaseFee") if raw.get("takerBaseFee") is not None else (clob_mkt or {}).get("taker_base_fee"),
        maker_base_fee=raw.get("makerBaseFee") if raw.get("makerBaseFee") is not None else (clob_mkt or {}).get("maker_base_fee"),
        clob_base_fee=clob_base,
        min_order_size=d(min_size if min_size is not None else 5),
        tick_size=d(tick if tick is not None else "0.01"),
        accepting_orders=raw.get("acceptingOrders"),
        active=raw.get("active"),
        closed=raw.get("closed"),
        outcome_prices=_parse_maybe_json(raw.get("outcomePrices")),
        outcomes=outcomes_list,
        complement_ok=complement_ok,
        fee_schedule_missing=fee_missing,
        skip_reason=skip_reason,
        fetched_at=iso(fetched),
        sources=sources,
    )


def discover_current_and_next(now_ts: int | None = None) -> dict[str, Market]:
    """Current window for every official 5m/15m series, plus the next window if within 30s of rollover."""
    if now_ts is None:
        now_ts = int(time.time())
    series, unmatched, sources = list_live_series(now_ts)
    if unmatched:
        log.warning("official 5m/15m catalog had unmatched events: %s", unmatched)
    found: dict[str, Market] = {}
    errors: list[str] = []
    # One full CLOB lookup per new window is enough; discover() is called
    # with include_clob=True here so token constraints are recorded once.
    for item in series:
        try:
            current = discover(item.tf, now_ts, asset=item.asset, include_clob=True)
            found[current.key()] = current
            remaining = current.end_unix - now_ts
            if remaining <= ROLLOVER_PREFETCH_SEC:
                nxt = discover(item.tf, current.end_unix, asset=item.asset, include_clob=True)
                found[nxt.key()] = nxt
        except Exception as e:  # noqa: BLE001
            msg = f"{item.asset}-{item.tf}: {e}"
            log.warning("discover failed for %s", msg)
            errors.append(msg)
    if not found:
        detail = "; ".join(errors) if errors else "official tag list was empty"
        raise RuntimeError(f"no official 5m/15m markets discovered: {detail}")
    catalog_meta = {
        "name": "gamma_events_tag_catalog",
        "unmatched": unmatched,
        "errors": errors,
        "tag_queries": [
            {k: v for k, v in src.items() if k in {"name", "tf", "url", "status", "fetched_at", "fetched_at_shanghai", "n_events", "tag_slug", "end_date_min", "end_date_max", "pages"}}
            for src in sources
        ],
    }
    for market in found.values():
        market.sources = list(market.sources) + [catalog_meta]
    return found


def refresh_resolution(market: Market) -> Market:
    """Re-read Gamma for closed/outcome fields. Used at window end."""
    updated = discover(market.tf, market.start_unix, asset=market.asset, include_clob=False)
    return updated


def refresh_resolution_for_key(key: str) -> Market:
    """Resolve a leftover ledger key after the window has left the live set."""
    parsed = parse_market_key(key)
    if parsed is None:
        raise RuntimeError(f"cannot parse leftover market key: {key}")
    asset, tf, start = parsed
    return discover(tf, start, asset=asset, include_clob=False)
