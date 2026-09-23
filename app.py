#!/usr/bin/env python3
"""
Polymarket Arb & Smart-Money Monitor
====================================
- Scans the most active Polymarket markets (Gamma API, paginated)
- Pulls live CLOB order books in batch
- Detects arbitrage / mispricing:
    * COMPLEMENT  : YES ask + NO ask < $1  (buy both -> guaranteed $1 payout)
    * MINT        : YES bid + NO bid > $1  (mint pair for $1, sell both)
    * EVENT_YES   : mutually-exclusive event, sum of all YES asks < $1
    * EVENT_NO    : mutually-exclusive event, sum of all NO asks < $N-1
  Event-level checks use the COMPLETE outcome set (fetched per event) and a
  stale-quote sanity filter (last-trade prices must sum ~$1).
- Ingests the global trade tape (Data API), attributes fills to the
  opportunity legs, and scores the wallets that captured the gap
- Enriches wallets with positions/PnL, portfolio value and PnL history
- Serves a self-contained dashboard + copy-trade order tickets

Read-only: public endpoints only. No keys, no trading from this service.
"""
import asyncio
import base64
import hashlib
import hmac
import json
import math
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import httpx
import autopilot
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, RedirectResponse

AP = autopilot.Autopilot()

GAMMA = "https://gamma-api.polymarket.com"
CLOB = "https://clob.polymarket.com"
DATA = "https://data-api.polymarket.com"
LB = "https://lb-api.polymarket.com"
PNLAPI = "https://user-pnl-api.polymarket.com"
POLY = "https://polymarket.com"

# ---------------------------------------------------------------- dashboard authentication
# Edit these values, then restart the server. Never reuse a wallet private key
# as an auth password. Put this dashboard behind HTTPS before using live mode.
AUTH_USERNAME = "admin"
AUTH_PASSWORD = "change-this-password-before-deploying"
AUTH_SESSION_SECRET = "change-this-to-a-long-random-secret"
AUTH_SESSION_COOKIE = "arb_monitor_session"
AUTH_SESSION_TTL = 12 * 3600
AUTH_COOKIE_SECURE = True   # Keep True behind HTTPS/Nginx; use False only for local HTTP testing.


def _password_ok(candidate):
    if not isinstance(candidate, str):
        return False
    a = hashlib.sha256(candidate.encode()).digest()
    b = hashlib.sha256(AUTH_PASSWORD.encode()).digest()
    return hmac.compare_digest(a, b)


def _make_session(username):
    exp = int(time.time()) + AUTH_SESSION_TTL
    payload = f"{username}|{exp}"
    sig = hmac.new(AUTH_SESSION_SECRET.encode(), payload.encode(), hashlib.sha256).hexdigest()
    raw = f"{payload}|{sig}".encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _session_user(request):
    token = request.cookies.get(AUTH_SESSION_COOKIE)
    if not token:
        return None
    try:
        padded = token + "=" * (-len(token) % 4)
        raw = base64.urlsafe_b64decode(padded.encode()).decode()
        username, exp_s, sig = raw.split("|", 2)
        payload = f"{username}|{exp_s}"
        expected = hmac.new(AUTH_SESSION_SECRET.encode(), payload.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(sig, expected):
            return None
        if username != AUTH_USERNAME or int(exp_s) < int(time.time()):
            return None
        return username
    except Exception:
        return None


async def dashboard_auth(request: Request, call_next):
    # Relative redirects keep working when Nginx mounts the app at /ipv/.
    path = request.url.path
    if path in ("/login", "/api/auth/login") or path.startswith("/favicon"):
        return await call_next(request)
    if _session_user(request):
        return await call_next(request)
    if path.startswith("/api/"):
        return JSONResponse({"error": "authentication required"}, status_code=401)
    return RedirectResponse(url="login", status_code=302)


BOOK_CHUNK = 150
TRADE_WINDOW_S = 900          # trades attributed if within 15 min of an opp
PAIR_WINDOW_S = 300           # both legs must be bought within 5 min
MIN_LEG_DEPTH = 5.0           # shares at best level for a leg to count


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


STATE = {
    "started_at": now_iso(),
    "scans": 0,
    "last_scan_at": None,
    "last_scan_ms": None,
    "markets_scanned": 0,
    "tokens_quoted": 0,
    "last_error": None,
    "phantoms": 0,            # implausible gaps filtered (stale quotes)
    "config": {
        "max_markets": 300,       # top-N markets by volume each scan
        "min_edge": 0.005,        # min edge in $ per $1 payout (0.5c)
        "fee_buffer": 0.002,      # $ of edge consumed by fees/slippage buffer
        "max_edge_pct": 25.0,     # gaps bigger than this are stale quotes
        "scan_interval": 20,      # seconds
        "opp_window_min": 15,     # keep vanished opps in "recent" this long
        "slippage": 0.02,         # default copy slippage (2%)
        "size_mult": 1.0,         # default copy size multiplier
        "seed_lb": 10,            # auto-watch top-N leaderboard wallets
    },
    "opps": {},           # id -> opp dict
    "opps_current": set(),
    "books_cache": {},    # token -> {"bid": (p,s)|None, "ask": (p,s)|None}
    "wallets": {},        # address -> wallet dict
    "top_pnl": {},        # window -> rows
    "top_pnl_at": None,
    "value_watch": [],
}

CLIENT = None
TRADE_CACHE = {}   # addr -> {ts, trades}
ENRICH_SEM = asyncio.Semaphore(8)


def new_wallet(addr, name=None, pseudonym=None):
    w = STATE["wallets"].get(addr)
    if w:
        if name and not w.get("name"):
            w["name"] = name
        if pseudonym and not w.get("pseudonym"):
            w["pseudonym"] = pseudonym
        return w
    w = {
        "address": addr,
        "name": name,
        "pseudonym": pseudonym,
        "manual": False,
        "seeded": False,
        "fills_in_opps": 0,
        "notional_in_opps": 0.0,
        "hot_notional": 0.0,
        "est_edge": 0.0,
        "edge_events": 0,
        "arb_pairs": 0,
        "first_seen": int(time.time()),
        "last_seen": int(time.time()),
        "trades": [],
        "pairs": {},
        "enriched_at": None,
        "pnl": None,
        "realized": None,
        "open_value": None,
        "invested": None,
        "portfolio_value": None,
        "pnl_series": None,
        "lb_amount_1d": None,
        "lb_amount_7d": None,
    }
    STATE["wallets"][addr] = w
    return w


def best_levels(book):
    """Return ((bid_price, bid_size), (ask_price, ask_size)); None if empty."""
    if not book:
        return None, None
    bids = book.get("bids") or []
    asks = book.get("asks") or []
    bb = ba = None
    for x in bids:
        try:
            p, s = float(x["price"]), float(x["size"])
        except Exception:
            continue
        if bb is None or p > bb[0]:
            bb = (p, s)
    for x in asks:
        try:
            p, s = float(x["price"]), float(x["size"])
        except Exception:
            continue
        if ba is None or p < ba[0]:
            ba = (p, s)
    return bb, ba


def opp_key(*parts):
    raw = "|".join(str(p) for p in parts)
    h = 0
    for ch in raw:
        h = (h * 31 + ord(ch)) % 2 ** 61
    return f"{parts[0]}-{h:015x}"


def parse_market(m):
    if not m.get("enableOrderBook") or m.get("closed") or not m.get("acceptingOrders", True):
        return None
    try:
        toks = json.loads(m["clobTokenIds"])
        outs = json.loads(m["outcomes"])
    except Exception:
        return None
    if len(toks) != 2 or len(outs) != 2:
        return None
    ev = (m.get("events") or [{}])[0] or {}
    return {
        "cid": m["conditionId"],
        "question": m["question"],
        "slug": m.get("slug") or "",
        "tokens": toks,
        "outcomes": outs,
        "vol24": m.get("volume24hr") or 0.0,
        "liq": m.get("liquidityNum") or 0.0,
        "neg": bool(ev.get("negRisk") or m.get("negRisk")),
        "ev_id": ev.get("id"),
        "ev_title": ev.get("title"),
        "ev_slug": ev.get("slug"),
        "one_day": m.get("oneDayPriceChange"),
        "last": m.get("lastTradePrice"),
        "spread": m.get("spread"),
        "fees": bool(m.get("feesEnabled")),
        "end": m.get("endDate"),
    }


def upsert_opp(opp):
    prev = STATE["opps"].get(opp["id"])
    if prev:
        prev["last_seen_at"] = now_iso()
        prev["last_seen_ts"] = int(time.time())
        prev["scans_seen"] = prev.get("scans_seen", 1) + 1
        prev["legs"] = opp["legs"]
        prev["cost"] = opp["cost"]
        prev["payout"] = opp["payout"]
        prev["edge"] = opp["edge"]
        prev["edge_pct"] = opp["edge_pct"]
        prev["max_size"] = opp["max_size"]
        prev["peak_edge_pct"] = max(prev.get("peak_edge_pct", 0.0), opp["edge_pct"])
    else:
        opp["detected_at"] = opp["last_seen_at"]
        opp["detected_ts"] = int(time.time())
        opp["scans_seen"] = 1
        opp["peak_edge_pct"] = opp["edge_pct"]
        STATE["opps"][opp["id"]] = opp


# ---------------------------------------------------------------- scanning
async def run_scan(client):
    t0 = time.time()
    cfg = STATE["config"]
    STATE["last_error"] = None

    # 1) top markets by volume — gamma caps 100/page, paginate
    raw_all = []
    for off in range(0, cfg["max_markets"], 100):
        r = await client.get(f"{GAMMA}/markets", params={
            "active": "true", "closed": "false", "limit": 100, "offset": off,
            "order": "volumeNum", "ascending": "false"})
        r.raise_for_status()
        page = r.json()
        if not page:
            break
        raw_all.extend(page)
        if len(page) < 100:
            break
    raw_all = raw_all[:cfg["max_markets"]]

    markets = []
    for m in raw_all:
        pm = parse_market(m)
        if pm:
            markets.append(pm)
    STATE["markets_scanned"] = len(markets)

    # 2) complete market sets for neg-risk events (top-N slice is incomplete)
    ev_keys = {}
    for m in markets:
        if m["neg"] and m["ev_id"] and m["ev_slug"]:
            ev_keys.setdefault((m["ev_id"], m["ev_slug"]), None)

    full_events = {}

    async def fetch_event(key):
        ev_id, slug = key
        try:
            rr = await client.get(f"{GAMMA}/events/slug/{slug}")
            rr.raise_for_status()
            ev = rr.json()
            ms = [pm for pm in (parse_market(m) for m in ev.get("markets", [])) if pm]
            full_events[ev_id] = ms
        except Exception as e:
            STATE["last_error"] = f"event {slug}: {e!r}"

    await asyncio.gather(*(fetch_event(k) for k in list(ev_keys)[:30]))

    # 3) batch books (market tokens + any extra event outcome tokens)
    all_tokens = []
    for m in markets:
        all_tokens.extend(m["tokens"])
    for ms in full_events.values():
        for m in ms:
            all_tokens.extend(m["tokens"])
    all_tokens = list(dict.fromkeys(all_tokens))
    books = {}
    for i in range(0, len(all_tokens), BOOK_CHUNK):
        chunk = [{"token_id": t} for t in all_tokens[i:i + BOOK_CHUNK]]
        try:
            rr = await client.post(f"{CLOB}/books", json=chunk)
            rr.raise_for_status()
            for b in rr.json():
                books[b.get("asset_id")] = b
        except Exception as e:
            STATE["last_error"] = f"books: {e!r}"
    STATE["tokens_quoted"] = len(books)
    STATE["books_cache"] = {
        t: {"bid": best_levels(bk)[0], "ask": best_levels(bk)[1]} for t, bk in books.items()
    }

    # 4) arbitrage / mispricing detection
    found = {}
    buf = cfg["fee_buffer"] + cfg["min_edge"]
    max_edge_pct = cfg["max_edge_pct"]

    def accept(oid, opp):
        if opp["edge_pct"] > max_edge_pct:
            STATE["phantoms"] += 1
            return
        found[oid] = opp

    for m in markets:
        bid_y, ask_y = best_levels(books.get(m["tokens"][0]))
        bid_n, ask_n = best_levels(books.get(m["tokens"][1]))
        url = f"{POLY}/{m['slug']}" if m["slug"] else None
        if ask_y and ask_n and ask_y[1] >= MIN_LEG_DEPTH and ask_n[1] >= MIN_LEG_DEPTH:
            cost = ask_y[0] + ask_n[0]
            if cost < 1.0 - buf:
                accept(opp_key("COMPLEMENT", m["cid"]), {
                    "id": opp_key("COMPLEMENT", m["cid"]), "type": "COMPLEMENT",
                    "title": m["question"], "url": url,
                    "cost": round(cost, 4), "payout": 1.0,
                    "edge": round(1.0 - cost, 4),
                    "edge_pct": round((1.0 - cost) / cost * 100, 3),
                    "max_size": round(min(ask_y[1], ask_n[1]), 1),
                    "last_seen_at": now_iso(), "last_seen_ts": int(time.time()),
                    "legs": [
                        {"label": m["question"], "condition_id": m["cid"], "token_id": m["tokens"][0],
                         "outcome": m["outcomes"][0], "side": "BUY", "price": ask_y[0], "depth": ask_y[1], "fees": m["fees"]},
                        {"label": m["question"], "condition_id": m["cid"], "token_id": m["tokens"][1],
                         "outcome": m["outcomes"][1], "side": "BUY", "price": ask_n[0], "depth": ask_n[1], "fees": m["fees"]},
                    ],
                    "note": "Buy YES + NO -> guaranteed $1.00 payout per pair at resolution.",
                })
        if bid_y and bid_n and bid_y[1] >= MIN_LEG_DEPTH and bid_n[1] >= MIN_LEG_DEPTH:
            rev = bid_y[0] + bid_n[0]
            if rev > 1.0 + buf:
                oid = opp_key("MINT", m["cid"])
                accept(oid, {
                    "id": oid, "type": "MINT",
                    "title": m["question"], "url": url,
                    "cost": 1.0, "payout": round(rev, 4),
                    "edge": round(rev - 1.0, 4),
                    "edge_pct": round((rev - 1.0) * 100, 3),
                    "max_size": round(min(bid_y[1], bid_n[1]), 1),
                    "last_seen_at": now_iso(), "last_seen_ts": int(time.time()),
                    "legs": [
                        {"label": m["question"], "condition_id": m["cid"], "token_id": m["tokens"][0],
                         "outcome": m["outcomes"][0], "side": "SELL", "price": bid_y[0], "depth": bid_y[1], "fees": m["fees"]},
                        {"label": m["question"], "condition_id": m["cid"], "token_id": m["tokens"][1],
                         "outcome": m["outcomes"][1], "side": "SELL", "price": bid_n[0], "depth": bid_n[1], "fees": m["fees"]},
                    ],
                    "note": "Mint (split) 1 YES+NO pair for $1.00, sell both legs into bids.",
                })

    # event-level: must use the COMPLETE mutually-exclusive outcome set
    ev_map = {}
    for m in markets:
        if m["neg"] and m["ev_id"]:
            ev_map.setdefault(m["ev_id"], []).append(m)
    for ev_id, mslice in ev_map.items():
        full = full_events.get(ev_id) or mslice
        if len(full) < 2:
            continue
        last_yes = [m["last"] for m in full if m["last"] is not None]
        sum_last = sum(last_yes)
        if not last_yes or not (0.5 <= sum_last <= 1.5):
            continue  # untraded or stale books -> no real gap
        yes_legs, no_legs = [], []
        ok_y = ok_n = True
        for m in full:
            _, ay = best_levels(books.get(m["tokens"][0]))
            _, an = best_levels(books.get(m["tokens"][1]))
            if ay and an and ay[1] >= MIN_LEG_DEPTH and an[1] >= MIN_LEG_DEPTH:
                yes_legs.append((m, ay))
                no_legs.append((m, an))
            else:
                ok_y = ok_n = False
        if yes_legs and ok_y:
            cost = sum(a[0] for _, a in yes_legs)
            if cost < 1.0 - buf:
                oid = opp_key("EVENT_YES", ev_id)
                accept(oid, {
                    "id": oid, "type": "EVENT_YES",
                    "title": mslice[0]["ev_title"] or "Neg-risk event",
                    "url": f"{POLY}/{mslice[0]['ev_slug']}" if mslice[0]["ev_slug"] else None,
                    "cost": round(cost, 4), "payout": 1.0,
                    "edge": round(1.0 - cost, 4),
                    "edge_pct": round((1.0 - cost) / cost * 100, 3),
                    "max_size": round(min(a[1] for _, a in yes_legs), 1),
                    "last_seen_at": now_iso(), "last_seen_ts": int(time.time()),
                    "legs": [
                        {"label": m["question"], "condition_id": m["cid"], "token_id": m["tokens"][0],
                         "outcome": "Yes", "side": "BUY", "price": a[0], "depth": a[1], "fees": m["fees"]}
                        for m, a in yes_legs
                    ],
                    "note": f"Buy YES on all {len(yes_legs)} mutually-exclusive outcomes -> exactly one pays $1.00.",
                })
        if no_legs and ok_n:
            n_out = len(no_legs)
            cost = sum(a[0] for _, a in no_legs)
            if cost < (n_out - 1) - buf:
                oid = opp_key("EVENT_NO", ev_id)
                accept(oid, {
                    "id": oid, "type": "EVENT_NO",
                    "title": mslice[0]["ev_title"] or "Neg-risk event",
                    "url": f"{POLY}/{mslice[0]['ev_slug']}" if mslice[0]["ev_slug"] else None,
                    "cost": round(cost, 4), "payout": float(n_out - 1),
                    "edge": round((n_out - 1) - cost, 4),
                    "edge_pct": round(((n_out - 1) - cost) / cost * 100, 3),
                    "max_size": round(min(a[1] for _, a in no_legs), 1),
                    "last_seen_at": now_iso(), "last_seen_ts": int(time.time()),
                    "legs": [
                        {"label": m["question"], "condition_id": m["cid"], "token_id": m["tokens"][1],
                         "outcome": "No", "side": "BUY", "price": a[0], "depth": a[1], "fees": m["fees"]}
                        for m, a in no_legs
                    ],
                    "note": f"Buy NO on all {n_out} outcomes -> {n_out - 1} of them must lose, each pays $1.00.",
                })

    for oid, opp in found.items():
        upsert_opp(opp)
    STATE["opps_current"] = set(found.keys())

    win_s = cfg["opp_window_min"] * 60
    now_ts = int(time.time())
    for oid in list(STATE["opps"].keys()):
        if now_ts - STATE["opps"][oid].get("last_seen_ts", 0) > win_s:
            del STATE["opps"][oid]

    # 5) value watch (undervalued / moving markets)
    watch = []
    for m in markets:
        by_ = best_levels(books.get(m["tokens"][0]))
        ask_y = by_[1]
        price = m["last"] or (ask_y[0] if ask_y else None)
        if price is None:
            continue
        signals = []
        od = m["one_day"]
        if od is not None and abs(od) >= 0.05 and m["vol24"] >= 25000:
            signals.append("momentum")
        if ask_y and (ask_y[0] <= 0.10 or ask_y[0] >= 0.90) and m["liq"] >= 1500 and m["vol24"] >= 5000:
            signals.append("cheap-tail" if ask_y[0] <= 0.10 else "near-certain")
        if m["spread"] is not None and m["spread"] >= 0.03 and m["vol24"] >= 20000:
            signals.append("wide-spread")
        if signals:
            watch.append({
                "cid": m["cid"],
                "question": m["question"],
                "slug": m["slug"],
                "url": f"{POLY}/{m['slug']}" if m["slug"] else None,
                "price": price,
                "one_day": od,
                "vol24": round(m["vol24"]),
                "liq": round(m["liq"]),
                "spread": m["spread"],
                "signals": signals,
                "end": m["end"],
            })
    watch.sort(key=lambda x: -x["vol24"])
    STATE["value_watch"] = watch[:30]

    STATE["scans"] += 1
    STATE["last_scan_at"] = now_iso()
    STATE["last_scan_ms"] = int((time.time() - t0) * 1000)


async def scan_loop(client):
    while True:
        try:
            await run_scan(client)
        except Exception as e:
            STATE["last_error"] = repr(e)
        await asyncio.sleep(max(5, STATE["config"]["scan_interval"]))


# ------------------------------------------------------------------ trades
async def ingest_trades(client):
    try:
        r = await client.get(f"{DATA}/trades", params={"limit": 1000})
        r.raise_for_status()
        trades = r.json()
    except Exception as e:
        STATE["last_error"] = f"trades: {e!r}"
        return

    win_s = STATE["config"]["opp_window_min"] * 60
    now_ts = int(time.time())
    opps_by_cid = {}
    for o in STATE["opps"].values():
        if now_ts - o.get("last_seen_ts", 0) <= win_s:
            for leg in o["legs"]:
                opps_by_cid.setdefault(leg["condition_id"], []).append(o)
    hot_cids = set(opps_by_cid.keys())
    for v in STATE["value_watch"]:
        if v.get("cid"):
            hot_cids.add(v["cid"])
    if not hot_cids:
        return

    for t in trades:
        ts = t.get("timestamp") or 0
        if ts < now_ts - TRADE_WINDOW_S:
            continue
        cid = t.get("conditionId")
        if cid not in hot_cids:
            continue
        addr = t.get("proxyWallet")
        if not addr:
            continue
        try:
            price, size = float(t["price"]), float(t["size"])
        except Exception:
            continue
        notional = price * size
        w = new_wallet(addr, t.get("name"), t.get("pseudonym"))
        w["last_seen"] = max(w.get("last_seen", ts), ts)
        w["first_seen"] = min(w.get("first_seen", ts), ts)
        if len(w["trades"]) < 24:
            w["trades"].insert(0, {
                "ts": ts, "side": t.get("side"), "price": price, "size": size,
                "usd": round(notional, 2), "title": t.get("title"), "outcome": t.get("outcome"),
                "slug": t.get("slug"), "token": t.get("asset"), "cid": cid,
            })
            w["trades"] = w["trades"][:24]

        opps = opps_by_cid.get(cid)
        if not opps:
            w["hot_notional"] = w.get("hot_notional", 0.0) + notional
            continue

        w["fills_in_opps"] += 1
        w["notional_in_opps"] += notional
        for o in opps:
            leg = next((l for l in o["legs"] if l["token_id"] == t.get("asset")), None)
            if leg and t.get("side") == "BUY" and price < leg["price"]:
                w["est_edge"] += (leg["price"] - price) * size
                w["edge_events"] += 1

        if t.get("side") == "BUY":
            pk = (addr, cid)
            pairs = w["pairs"]
            info = pairs.get(pk)
            if not info or now_ts - info["ts"] > PAIR_WINDOW_S:
                info = {"ts": now_ts, "a": None, "b": None, "counted": False}
                pairs[pk] = info
            side_key = "a" if t.get("asset") == opps[0]["legs"][0]["token_id"] else "b"
            cell = info.get(side_key)
            if cell is None:
                info[side_key] = {"cost": notional, "size": size}
            else:
                cell["cost"] += notional
                cell["size"] += size
            if info["a"] and info["b"] and not info["counted"]:
                info["counted"] = True
                a, b = info["a"], info["b"]
                sz = min(a["size"], b["size"])
                per = (a["cost"] / a["size"]) + (b["cost"] / b["size"])
                fee = STATE["config"]["fee_buffer"]
                if per < 1.0 - fee and sz > 0:
                    w["est_edge"] += (1.0 - per) * sz
                    w["arb_pairs"] += 1
    for w in STATE["wallets"].values():
        for k in [k for k, v in w["pairs"].items() if now_ts - v["ts"] > PAIR_WINDOW_S * 4]:
            del w["pairs"][k]


async def ingest_loop(client):
    while True:
        try:
            await ingest_trades(client)
        except Exception as e:
            STATE["last_error"] = f"ingest: {e!r}"
        await asyncio.sleep(12)


def wallet_summaries():
    out = []
    for w in STATE["wallets"].values():
        if w["fills_in_opps"] == 0 and not w.get("manual") and not w.get("seeded") \
                and w.get("hot_notional", 0) < 250:
            continue
        out.append({
            "address": w["address"],
            "name": w.get("name"),
            "pseudonym": w.get("pseudonym"),
            "score": wallet_score(w),
            "fills": w["fills_in_opps"],
            "notional": round(w["notional_in_opps"], 2),
            "hot": round(w.get("hot_notional", 0.0), 2),
            "est_edge": round(w["est_edge"], 2),
            "edge_events": w["edge_events"],
            "arb_pairs": w["arb_pairs"],
            "pnl": w.get("pnl"),
            "realized": w.get("realized"),
            "open_value": w.get("open_value"),
            "portfolio_value": w.get("portfolio_value"),
            "last_seen": w.get("last_seen"),
            "first_seen": w.get("first_seen"),
            "trades_count": len(w.get("trades", [])),
            "lb_1d": w.get("lb_amount_1d"),
            "lb_7d": w.get("lb_amount_7d"),
            "manual": w.get("manual", False),
            "seeded": w.get("seeded", False),
            "enriched_at": w.get("enriched_at"),
        })
    out.sort(key=lambda x: -x["score"])
    return out[:60]


async def autopilot_loop(client):
    while True:
        await asyncio.sleep(20)
        try:
            await AP.tick(client, STATE, wallet_summaries())
        except Exception as e:
            STATE["last_error"] = f"autopilot: {e!r}"


# ---------------------------------------------------------------- enrichment
def wallet_score(w):
    s = w["est_edge"] * 1.0
    s += min(w["fills_in_opps"], 30) * 0.4
    s += w["arb_pairs"] * 4.0
    s += math.log10(1 + w["notional_in_opps"]) * 2.0
    s += math.log10(1 + w.get("hot_notional", 0.0)) * 0.5
    if w.get("pnl") is not None and w["pnl"] > 0:
        s += min(w["pnl"] / 5000.0, 3.0)
    if w.get("lb_amount_1d") is not None:
        s += 5.0
    return round(s, 3)


async def enrich_wallet(client, w, with_series):
    async with ENRICH_SEM:
        try:
            r = await client.get(f"{DATA}/positions", params={"user": w["address"], "limit": 300})
            r.raise_for_status()
            pos = r.json()
            w["pnl"] = round(sum(p.get("cashPnl") or 0 for p in pos), 2)
            w["realized"] = round(sum(p.get("realizedPnl") or 0 for p in pos), 2)
            w["open_value"] = round(sum(p.get("currentValue") or 0 for p in pos if not p.get("redeemable")), 2)
            w["invested"] = round(sum(p.get("initialValue") or 0 for p in pos), 2)
        except Exception:
            pass
        try:
            r = await client.get(f"{DATA}/value", params={"user": w["address"]})
            r.raise_for_status()
            v = r.json()
            if isinstance(v, list) and v:
                w["portfolio_value"] = round(v[0].get("value") or 0, 2)
            elif isinstance(v, dict):
                w["portfolio_value"] = round(v.get("value") or 0, 2)
        except Exception:
            pass
        if with_series and w.get("pnl_series") is None:
            try:
                r = await client.get(f"{PNLAPI}/user-pnl", params={
                    "user_address": w["address"], "interval": "all", "fidelity": "1d"})
                r.raise_for_status()
                pts = r.json()
                if isinstance(pts, list):
                    w["pnl_series"] = [{"t": p.get("t"), "p": round(p.get("p") or 0, 2)} for p in pts[-120:]]
            except Exception:
                pass
        w["enriched_at"] = int(time.time())


async def enrich_loop(client):
    while True:
        try:
            picked = set()
            ranked = sorted(STATE["wallets"].values(), key=wallet_score, reverse=True)
            for w in ranked[:10]:
                picked.add(w["address"])
            for w in STATE["wallets"].values():
                if w.get("manual") or w.get("seeded"):
                    picked.add(w["address"])
            to_do = [STATE["wallets"][a] for a in picked
                     if STATE["wallets"][a].get("enriched_at") is None
                     or time.time() - STATE["wallets"][a]["enriched_at"] > 90]
            if to_do:
                await asyncio.gather(*(enrich_wallet(client, w, i < 6) for i, w in enumerate(to_do[:20])))
        except Exception as e:
            STATE["last_error"] = f"enrich: {e!r}"
        await asyncio.sleep(30)


async def leaderboard_loop(client):
    while True:
        try:
            rows = {}
            for window in ("1d", "7d"):
                try:
                    r = await client.get(f"{LB}/profit", params={"window": window, "limit": 30, "rankType": "pnl"})
                    r.raise_for_status()
                    data = r.json()
                    rows[window] = [
                        {"address": x.get("proxyWallet"), "amount": round(x.get("amount") or 0, 2),
                         "name": x.get("name") or x.get("pseudonym")}
                        for x in data if x.get("proxyWallet")
                    ]
                    for x in rows[window]:
                        w = STATE["wallets"].get(x["address"])
                        if w:
                            w[f"lb_amount_{'1d' if window == '1d' else '7d'}"] = x["amount"]
                except Exception:
                    pass
            STATE["top_pnl"] = rows
            STATE["top_pnl_at"] = now_iso()
            # seed top leaderboard wallets into Smart Money tracking
            n_seed = STATE["config"].get("seed_lb", 10)
            if n_seed and "1d" in rows:
                for x in rows["1d"][:n_seed]:
                    w = new_wallet(x["address"], x.get("name"), x.get("name"))
                    w["seeded"] = True
        except Exception:
            pass
        await asyncio.sleep(300)


# ------------------------------------------------------------------ export
def py_export_orders(orders, header):
    lines = [
        "#!/usr/bin/env python3",
        header,
        "#",
        "# Install:  pip install py-clob-client",
        "# Keys:     export POLYMARKET_PK=<your private key>",
        "#           export POLYMARKET_FUNDER=<your Polymarket proxy address>   # optional",
        "# Run:      python copy_orders.py",
        "#",
        "import os",
        "from py_clob_client.client import ClobClient",
        "from py_clob_client.clob_types import OrderArgs, OrderType",
        "from py_clob_client.order_builder.constants import BUY, SELL",
        "",
        'HOST = "https://clob.polymarket.com"',
        "CHAIN_ID = 137",
        'PK = os.environ["POLYMARKET_PK"]',
        'FUNDER = os.environ.get("POLYMARKET_FUNDER")',
        "",
        "client = ClobClient(HOST, key=PK, chain_id=CHAIN_ID)",
        "if FUNDER:",
        "    client = ClobClient(HOST, key=PK, chain_id=CHAIN_ID, funder=FUNDER)",
        "client.set_api_creds(client.create_or_derive_api_creds())",
        "",
        "# (title, outcome, side, token_id, limit_price, shares)",
        "ORDERS = [",
    ]
    for o in orders:
        side = "BUY" if o["side"] == "BUY" else "SELL"
        lines.append(f"    ({o['title']!r}, {o['outcome']!r}, {side}, {o['token_id']!r}, {o['price']}, {o['size']}),")
    lines += [
        "]",
        "",
        "for title, outcome, side, token_id, price, shares in ORDERS:",
        "    try:",
        "        args = OrderArgs(price=price, size=shares, side=side, token_id=token_id)",
        "        signed = client.create_order(args)",
        "        resp = client.post_order(signed, OrderType.GTC)",
        "        print(f\"POSTED {title} | {outcome} | {side} {shares} @ {price} | {resp}\")",
        "    except Exception as e:",
        "        print(f\"FAILED {title}: {e}\")",
        "",
    ]
    return "\n".join(lines)


# ------------------------------------------------------------------ app
@asynccontextmanager
async def lifespan(app):
    global CLIENT
    CLIENT = httpx.AsyncClient(timeout=httpx.Timeout(25), headers={"User-Agent": "arb-monitor/1.0"})
    tasks = [
        asyncio.create_task(scan_loop(CLIENT)),
        asyncio.create_task(ingest_loop(CLIENT)),
        asyncio.create_task(enrich_loop(CLIENT)),
        asyncio.create_task(leaderboard_loop(CLIENT)),
        asyncio.create_task(autopilot_loop(CLIENT)),
    ]
    yield
    for t in tasks:
        t.cancel()
    await CLIENT.aclose()


app = FastAPI(lifespan=lifespan, title="Polymarket Arb & Smart-Money Monitor")
app.middleware("http")(dashboard_auth)


@app.get("/login", response_class=HTMLResponse)
async def login_page():
    return """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Arb Monitor Login</title>
<style>
:root{color-scheme:dark}*{box-sizing:border-box}body{margin:0;min-height:100vh;display:grid;place-items:center;background:#0a0e15;color:#d7e0ee;font:15px system-ui,sans-serif}
.card{width:min(390px,calc(100vw - 32px));background:#121927;border:1px solid #1f2a3d;border-radius:14px;padding:24px;box-shadow:0 18px 60px #0008}
h1{font-size:18px;margin:0 0 4px}p{color:#7d8ca3;font-size:13px;margin:0 0 20px}label{display:block;color:#7d8ca3;font-size:12px;text-transform:uppercase;letter-spacing:.08em;margin:12px 0 5px}input{width:100%;background:#0a0e15;border:1px solid #1f2a3d;color:#d7e0ee;border-radius:7px;padding:10px;font-size:15px}button{width:100%;margin-top:18px;background:#12324a;border:1px solid #1d5578;color:#39c2ff;border-radius:8px;padding:10px;font-weight:700;font-size:14px}#msg{min-height:20px;margin-top:12px;color:#ff5c6c;font-size:13px}.note{margin-top:16px;font-size:12px;color:#54637c}
</style></head><body><form class="card" id="login"><h1>◮ Polymarket Arb Monitor</h1><p>Authenticated dashboard</p>
<label>Username</label><input id="user" autocomplete="username" required>
<label>Password</label><input id="pass" type="password" autocomplete="current-password" required>
<button>Sign in</button><div id="msg"></div><div class="note">Change the configured credentials in the authentication block in app.py, then restart the service.</div></form>
<script>
const f=document.getElementById('login'),m=document.getElementById('msg');
f.addEventListener('submit',async e=>{e.preventDefault();m.textContent='';try{const r=await fetch('api/auth/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({username:document.getElementById('user').value,password:document.getElementById('pass').value})});const d=await r.json();if(!r.ok)throw new Error(d.error||'Sign-in failed');location.href='./';}catch(e){m.textContent=e.message;}});
</script></body></html>"""


@app.post("/api/auth/login")
async def auth_login(req: Request):
    try:
        data = await req.json()
    except Exception:
        data = {}
    username = str(data.get("username") or "")
    password = data.get("password")
    if not hmac.compare_digest(username, AUTH_USERNAME) or not _password_ok(password):
        return JSONResponse({"error": "invalid username or password"}, status_code=401)
    resp = JSONResponse({"ok": True})
    resp.set_cookie(AUTH_SESSION_COOKIE, _make_session(username), max_age=AUTH_SESSION_TTL,
                    httponly=True, samesite="lax", secure=AUTH_COOKIE_SECURE, path="/")
    return resp


@app.post("/api/auth/logout")
async def auth_logout():
    resp = JSONResponse({"ok": True})
    resp.delete_cookie(AUTH_SESSION_COOKIE, path="/")
    return resp


@app.get("/api/auth/me")
async def auth_me(req: Request):
    return {"authenticated": True, "username": _session_user(req)}


@app.get("/", response_class=HTMLResponse)
async def index():
    with open(__file__.replace("app.py", "index.html"), "r") as f:
        return f.read()


@app.get("/api/health")
async def health():
    return {"ok": True, "scans": STATE["scans"]}


@app.get("/api/state")
async def api_state():
    return {
        "started_at": STATE["started_at"],
        "scans": STATE["scans"],
        "last_scan_at": STATE["last_scan_at"],
        "last_scan_ms": STATE["last_scan_ms"],
        "markets_scanned": STATE["markets_scanned"],
        "tokens_quoted": STATE["tokens_quoted"],
        "last_error": STATE["last_error"],
        "phantoms": STATE["phantoms"],
        "config": STATE["config"],
        "counts": {
            "opps_current": len(STATE["opps_current"]),
            "opps_recent": len(STATE["opps"]),
            "wallets": len(STATE["wallets"]),
            "value_watch": len(STATE["value_watch"]),
        },
        "biggest_edge": max((o["edge_pct"] for o in STATE["opps"].values()), default=None),
    }


@app.get("/api/opps")
async def api_opps():
    cur = [STATE["opps"][i] for i in STATE["opps_current"] if i in STATE["opps"]]
    cur.sort(key=lambda o: -o["edge_pct"])
    recent = [o for o in STATE["opps"].values() if o["id"] not in STATE["opps_current"]]
    recent.sort(key=lambda o: -o.get("last_seen_ts", 0))
    return {"current": cur, "recent": recent[:40]}


@app.get("/api/wallets")
async def api_wallets():
    return wallet_summaries()


@app.get("/api/wallet/{addr}")
async def api_wallet(addr: str):
    w = STATE["wallets"].get(addr)
    if not w:
        return JSONResponse({"error": "not tracked"}, status_code=404)
    cached = TRADE_CACHE.get(addr)
    if not cached or time.time() - cached["ts"] > 30:
        try:
            r = await CLIENT.get(f"{DATA}/trades", params={"user": addr, "limit": 60})
            r.raise_for_status()
            data = [
                {"ts": t.get("timestamp"), "side": t.get("side"), "price": t.get("price"),
                 "size": t.get("size"), "usd": round((t.get("price") or 0) * (t.get("size") or 0), 2),
                 "title": t.get("title"), "outcome": t.get("outcome"), "slug": t.get("slug")}
                for t in r.json()
            ]
            TRADE_CACHE[addr] = {"ts": time.time(), "trades": data}
            cached = TRADE_CACHE[addr]
        except Exception:
            pass
    body = {k: w.get(k) for k in (
        "address", "name", "pseudonym", "fills_in_opps",
        "notional_in_opps", "hot_notional", "est_edge", "edge_events", "arb_pairs",
        "first_seen", "last_seen", "pnl", "realized", "open_value", "invested",
        "portfolio_value", "pnl_series", "lb_amount_1d", "lb_amount_7d")}
    body["score"] = wallet_score(w)
    body["trades"] = cached["trades"] if cached else []
    return body


@app.get("/api/valuewatch")
async def api_valuewatch():
    return STATE["value_watch"]


@app.get("/api/top")
async def api_top():
    return {"at": STATE["top_pnl_at"], "rows": STATE["top_pnl"]}


@app.post("/api/watch")
async def api_watch(req: Request):
    data = await req.json()
    addr = (data.get("address") or "").strip()
    if not addr.startswith("0x") or len(addr) != 42:
        return JSONResponse({"error": "bad address"}, status_code=400)
    w = new_wallet(addr, data.get("name"), data.get("pseudonym"))
    w["manual"] = True
    try:
        await enrich_wallet(CLIENT, w, True)
    except Exception:
        pass
    return {"ok": True}


@app.post("/api/config")
async def api_config(req: Request):
    data = await req.json()
    cfg = STATE["config"]
    rules = {
        "max_markets": (50, 1000, int),
        "min_edge": (0.001, 0.05, float),
        "fee_buffer": (0.0, 0.05, float),
        "max_edge_pct": (1.0, 100.0, float),
        "scan_interval": (5, 120, int),
        "opp_window_min": (1, 120, int),
        "slippage": (0.0, 0.2, float),
        "size_mult": (0.1, 10.0, float),
        "seed_lb": (0, 30, int),
    }
    for k, (lo, hi, typ) in rules.items():
        if k in data:
            try:
                v = typ(float(data[k]))
                if lo <= v <= hi:
                    cfg[k] = v
            except Exception:
                pass
    return {"config": cfg}


@app.get("/api/copy")
async def api_copy(wallet: str, n: int = 12, slippage: float = None, size_mult: float = None):
    w = STATE["wallets"].get(wallet)
    if not w:
        return JSONResponse({"error": "not tracked"}, status_code=404)
    cfg = STATE["config"]
    sl = cfg["slippage"] if slippage is None else slippage
    sm = cfg["size_mult"] if size_mult is None else size_mult
    try:
        r = await CLIENT.get(f"{DATA}/trades", params={"user": wallet, "limit": 200})
        r.raise_for_status()
        trades = r.json()
    except Exception as e:
        return JSONResponse({"error": repr(e)}, status_code=502)
    cutoff = time.time() - 48 * 3600
    orders = []
    for t in trades:
        if (t.get("timestamp") or 0) < cutoff:
            continue
        try:
            p, s = float(t["price"]), float(t["size"])
        except Exception:
            continue
        orders.append({
            "ts": t.get("timestamp"),
            "title": t.get("title"),
            "slug": t.get("slug"),
            "outcome": t.get("outcome"),
            "side": t.get("side"),
            "token_id": t.get("asset"),
            "their_price": p,
            "their_size": round(s, 2),
            "their_usd": round(p * s, 2),
            "price": min(0.99, round(p * (1 + sl), 2)),
            "size": round(s * sm, 2),
            "usd": round(p * s * sm, 2),
            "url": f"{POLY}/{t.get('slug')}" if t.get("slug") else None,
            "note": "mirror BUY" if t.get("side") == "BUY" else "mirror SELL (requires holdings)",
        })
        if len(orders) >= n:
            break
    header = (f"# Copy-trade ticket for {w.get('name') or w.get('pseudonym') or wallet}\n"
              f"# Generated {now_iso()} by Polymarket Arb & Smart-Money Monitor")
    return {"wallet": wallet, "name": w.get("name") or w.get("pseudonym"),
            "orders": orders, "script": py_export_orders(orders, header)}


@app.get("/api/export-opp")
async def api_export_opp(oid: str):
    o = STATE["opps"].get(oid)
    if not o:
        return JSONResponse({"error": "not found"}, status_code=404)
    orders = [
        {"title": o["title"], "outcome": leg["outcome"], "side": leg["side"],
         "token_id": leg["token_id"], "price": leg["price"],
         "size": min(leg["depth"], o.get("max_size") or leg["depth"])}
        for leg in o["legs"]
    ]
    header = (f"# Arb ticket: {o['type']} | {o['title']}\n"
              f"# Cost {o['cost']} -> payout {o['payout']} | edge {o['edge_pct']}% | detected {o.get('detected_at')}")
    if o["type"] == "MINT":
        header += ("\n# NOTE: mint (split) the YES+NO pairs first via the Polymarket UI\n"
                   "#       (trade page -> 'Split' / CTF splitCtf), then run the SELL orders below.")
    return PlainTextResponse(py_export_orders(orders, header), media_type="text/plain")


@app.post("/api/autopilot/setup")
async def api_autopilot_setup(req: Request):
    data = await req.json()
    addr = (data.get("address") or "").strip()
    if not addr.startswith("0x") or len(addr) != 42:
        return JSONResponse({"error": "bad public wallet address"}, status_code=400)
    w = new_wallet(addr)
    w["manual"] = True
    try:
        await enrich_wallet(CLIENT, w, True)
    except Exception:
        pass
    # Selecting a public target starts the safe paper loop, never live trading.
    AP.apply_config({"copy_target": addr, "mode": "paper", "running": True, "killed": False})
    return {"ok": True, "target": addr, "status": AP.status(STATE.get("books_cache"))}


@app.get("/api/autopilot")
async def api_autopilot():
    return AP.status(STATE.get("books_cache"))


@app.post("/api/autopilot/config")
async def api_autopilot_config(req: Request):
    data = await req.json()
    AP.apply_config(data)
    if "initial_capital" in data:
        AP.set_initial_capital(data["initial_capital"])
    return AP.status(STATE.get("books_cache"))


@app.post("/api/autopilot/action")
async def api_autopilot_action(req: Request):
    data = await req.json()
    a = data.get("action")
    if a == "kill":
        AP.cfg["killed"] = True
        AP.cfg["running"] = False
    elif a == "resume":
        AP.cfg["killed"] = False
        AP.cfg["running"] = True
    elif a == "start":
        AP.cfg["running"] = True
    elif a == "stop":
        AP.cfg["running"] = False
    elif a == "reset_paper":
        AP.reset_paper()
    AP.save()
    return AP.status(STATE.get("books_cache"))


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")
