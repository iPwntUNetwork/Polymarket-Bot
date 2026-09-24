"""Wallet accounting helpers for Polymarket profile-compatible metrics.

The Data API ``positions`` response contains both open and historical rows.  Summing
``cashPnl`` across that response double-counts settled positions in some API
versions.  This module deliberately prefers the same cumulative series used by
the public profile and only falls back to open positions when that series is not
available.
"""
from __future__ import annotations

from collections import defaultdict, deque
from statistics import median
from typing import Any, Iterable


def _number(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def profile_pnl(series: Iterable[dict[str, Any]] | None) -> float | None:
    """Return the latest cumulative profile PnL, not a sum of position rows."""
    points = [p for p in (series or []) if isinstance(p, dict) and p.get("p") is not None]
    if not points:
        return None
    points.sort(key=lambda p: _number(p.get("t")))
    return round(_number(points[-1].get("p")), 2)


def open_position_fallback(positions: Iterable[dict[str, Any]] | None) -> dict[str, float]:
    """Conservative fallback for when the profile PnL endpoint is unavailable.

    Only non-redeemable, non-zero open positions are included.  ``cashPnl`` is
    not added to ``realizedPnl`` because that is the source of the historical
    double count; for open rows, current value minus cost is the mark-to-market
    value.
    """
    open_rows = []
    for position in positions or []:
        if not isinstance(position, dict) or position.get("redeemable"):
            continue
        size = _number(position.get("size"))
        if size <= 0:
            continue
        current = position.get("currentValue")
        initial = position.get("initialValue")
        if current is None or initial is None:
            continue
        open_rows.append((_number(current) - _number(initial), _number(current), _number(initial)))
    return {
        "pnl": round(sum(row[0] for row in open_rows), 2),
        "open_value": round(sum(row[1] for row in open_rows), 2),
        "invested": round(sum(row[2] for row in open_rows), 2),
    }


def fill_stats(trades: Iterable[dict[str, Any]] | None) -> dict[str, Any]:
    """Compute conservative FIFO stats from observed fills.

    A win is counted only for a completed BUY->SELL round trip, so unresolved
    inventory cannot inflate the hit rate.  The result is intentionally labelled
    as observed/crude by callers because it is based on the retained fill tape.
    """
    lots: dict[str, deque[tuple[float, float, float]]] = defaultdict(deque)
    wins = losses = 0
    holds: list[float] = []
    notionals: list[float] = []
    for trade in sorted((t for t in (trades or []) if isinstance(t, dict)),
                        key=lambda t: _number(t.get("timestamp", t.get("ts")))):
        token = str(trade.get("asset") or trade.get("token") or "")
        if not token:
            continue
        price = _number(trade.get("price"))
        size = _number(trade.get("size"))
        if price <= 0 or size <= 0:
            continue
        notionals.append(price * size)
        side = str(trade.get("side") or "").upper()
        ts = _number(trade.get("timestamp", trade.get("ts")))
        if side == "BUY":
            lots[token].append((size, price, ts))
            continue
        if side != "SELL":
            continue
        remaining = size
        while remaining > 1e-9 and lots[token]:
            lot_size, buy_price, buy_ts = lots[token][0]
            matched = min(remaining, lot_size)
            pnl = (price - buy_price) * matched
            if pnl > 0:
                wins += 1
            else:
                losses += 1
            if ts >= buy_ts:
                holds.append(ts - buy_ts)
            remaining -= matched
            if matched >= lot_size - 1e-9:
                lots[token].popleft()
            else:
                lots[token][0] = (lot_size - matched, buy_price, buy_ts)
    completed = wins + losses
    return {
        "hit_rate": round(wins / completed, 4) if completed else None,
        "median_hold_s": round(median(holds), 1) if holds else None,
        "avg_fill": round(sum(notionals) / len(notionals), 2) if notionals else None,
        "completed_round_trips": completed,
    }


def history_days(series: Iterable[dict[str, Any]] | None, first_seen: float | None) -> float:
    """Return the oldest known profile/fill age in days."""
    times = [_number(p.get("t")) for p in (series or []) if isinstance(p, dict) and p.get("t")]
    if first_seen:
        times.append(_number(first_seen))
    if not times:
        return 0.0
    import time
    return max(0.0, (time.time() - min(times)) / 86400.0)
