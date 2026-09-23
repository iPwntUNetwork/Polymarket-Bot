#!/usr/bin/env python3
"""
Autopilot engine for the Polymarket Arb & Smart-Money Monitor.
- Decides on its own: takes live arb gaps + mirrors top smart-money fills
- Paper mode (default): simulated fills at live book prices, simulated P&L
- Live mode: posts real GTC orders via py-clob-client (requires live_keys.json)
- Risk manager: per-trade cap, position cap, daily trade cap, cash reserve, kill switch
- State persists to autopilot_state.json (survives restarts / sandbox resets)
"""
import asyncio
import json
import math
import os
import time
from datetime import datetime, timezone

GAMMA = "https://gamma-api.polymarket.com"
CLOB = "https://clob.polymarket.com"
DATA = "https://data-api.polymarket.com"

STATE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "autopilot_state.json")
KEYS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "live_keys.json")

DAY = 86400


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class LiveBroker:
    """Thin wrapper over py-clob-client; lazy-loads keys from live_keys.json."""

    def __init__(self):
        self.client = None
        self.funder = None
        self.error = "keys not loaded"
        self._loaded_at = 0

    def load(self):
        if not os.path.exists(KEYS_FILE):
            self.error = "no live_keys.json (create {\"pk\": \"0x..\", \"funder\": \"0x..\"})"
            return False
        try:
            d = json.load(open(KEYS_FILE))
            pk = (d.get("pk") or "").strip()
            funder = (d.get("funder") or "").strip() or None
            if not pk.startswith("0x") or len(pk) != 66:
                self.error = "live_keys.json: 'pk' must be a 0x private key"
                return False
            from py_clob_client.client import ClobClient
            kwargs = {"key": pk, "chain_id": 137}
            if funder:
                kwargs["funder"] = funder
            client = ClobClient("https://clob.polymarket.com", **kwargs)
            client.set_api_creds(client.create_or_derive_api_creds())
            self.client, self.funder, self.error = client, funder, None
            self._loaded_at = time.time()
            return True
        except Exception as e:
            self.error = repr(e)
            return False

    def ready(self):
        if self.client and time.time() - self._loaded_at < 3600 and not self.error:
            return True
        if not self.client:
            return self.load()
        return not self.error


class Autopilot:
    def __init__(self):
        self.cfg = {
            "running": True,
            "killed": False,
            "mode": "paper",            # paper | live
            "initial_capital": 1000.0,
            "max_per_trade": 250.0,     # $ notional per arb/copy order set
            "copy_max_per_trade": 100.0,
            "min_auto_edge_pct": 0.15,  # min gross edge to auto-take an arb
            "copy_size_mult": 0.1,      # fraction of the wallet's size to mirror
            "copy_slippage": 0.03,
            "max_open_positions": 25,
            "min_cash_reserve": 100.0,
            "max_daily_trades": 60,
            "max_takes_per_opp": 3,
            "copy_lookback_min": 10,    # only mirror fills newer than this
            "copy_target": "",           # optional public wallet address to mirror
        }
        self.cash = self.cfg["initial_capital"]
        self.initial = self.cfg["initial_capital"]
        self.positions = {}     # token -> {shares, avg, cost, cid, title, outcome, entry_ts, source}
        self.trades = []         # newest first
        self.open_orders = {}    # order_id -> {...} (live mode)
        self.wallet_mirrors = {}  # addr -> ts of last mirrored fill
        self.opp_takes = {}       # opp id -> times taken this session
        self.stats = {
            "realized": 0.0, "trades_today": 0, "day_key": "",
            "arbs_taken": 0, "copies_taken": 0, "redemptions": 0, "cancels": 0,
        }
        self.last_tick = None
        self.last_action = "initializing"
        self.last_error = None
        self.mark_cache = {}    # token -> (ts, mark_price)
        self._load()
        self.broker = LiveBroker()

    # ------------------------------------------------------------ persistence
    def _load(self):
        try:
            if os.path.exists(STATE_FILE):
                d = json.load(open(STATE_FILE))
                saved_cfg = d.get("cfg", {})
                # Upgrade untouched, empty accounts created with the old $10k default.
                # Preserve any account that has traded or has an explicitly different balance.
                migrate_empty_default = (
                    saved_cfg.get("initial_capital") == 10000.0
                    and d.get("initial", 10000.0) == 10000.0
                    and d.get("cash", 10000.0) == 10000.0
                    and not d.get("positions")
                    and not d.get("trades")
                )
                self.cfg.update(saved_cfg)
                self.cash = d.get("cash", self.cash)
                self.initial = d.get("initial", self.initial)
                if migrate_empty_default:
                    self.cfg["initial_capital"] = 1000.0
                    self.cash = self.initial = 1000.0
                self.positions = d.get("positions", {})
                self.trades = d.get("trades", [])[:200]
                self.wallet_mirrors = d.get("wallet_mirrors", {})
                self.opp_takes = d.get("opp_takes", {})
                self.stats = d.get("stats", self.stats)
        except Exception:
            pass

    def save(self):
        try:
            json.dump({
                "cfg": self.cfg, "cash": self.cash, "initial": self.initial,
                "positions": self.positions, "trades": self.trades[:200],
                "wallet_mirrors": self.wallet_mirrors, "opp_takes": self.opp_takes,
                "stats": self.stats, "saved_at": now_iso(),
            }, open(STATE_FILE, "w"), indent=1)
        except Exception:
            pass

    # ------------------------------------------------------------ accounting
    def _day_key(self):
        return time.strftime("%Y-%m-%d", time.gmtime())

    def _can_trade(self):
        if self.cfg["killed"] or not self.cfg["running"]:
            return False
        if self.stats["day_key"] != self._day_key():
            self.stats["day_key"] = self._day_key()
            self.stats["trades_today"] = 0
        return (self.cash > self.cfg["min_cash_reserve"]
                and self.stats["trades_today"] < self.cfg["max_daily_trades"]
                and len(self.positions) < self.cfg["max_open_positions"])

    def _mark(self, token, books_cache, last_price=None):
        hit = self.mark_cache.get(token)
        if hit and time.time() - hit[0] < 60:
            return hit[1]
        bk = (books_cache or {}).get(token)
        mark = None
        if bk:
            bid, ask = bk.get("bid"), bk.get("ask")
            if bid:
                mark = bid[0]
            elif ask and ask[0] < 1:
                mark = 1 - ask[0]
        if mark is None and last_price:
            mark = last_price
        if mark is None:
            mark = 0.5
        mark = max(0.0, min(1.0, mark))
        self.mark_cache[token] = (time.time(), mark)
        return mark

    def equity(self, books_cache=None):
        val = 0.0
        for token, p in self.positions.items():
            val += p["shares"] * self._mark(token, books_cache, p.get("last_price"))
        return self.cash + val

    def upnl(self, books_cache=None):
        v = 0.0
        for token, p in self.positions.items():
            v += p["shares"] * self._mark(token, books_cache, p.get("last_price")) - p["cost"]
        return v

    def _log(self, src, title, outcome, side, price, shares, usd, note="", order_id=None):
        self.trades.insert(0, {
            "ts": int(time.time()), "src": src, "title": title, "outcome": outcome,
            "side": side, "price": round(price, 4), "shares": round(shares, 2),
            "usd": round(usd, 2), "note": note, "order_id": order_id,
        })
        self.trades = self.trades[:200]
        if src in ("ARB", "ARB-LIVE", "COPY"):
            self.stats["trades_today"] += 1

    def _add_position(self, token, cid, title, outcome, shares, price, source):
        p = self.positions.get(token)
        cost = shares * price
        if p:
            tot = p["shares"] + shares
            p["avg"] = (p["shares"] * p["avg"] + cost) / tot
            p["shares"] = tot
            p["cost"] += cost
        else:
            self.positions[token] = {
                "token": token, "cid": cid, "title": title, "outcome": outcome,
                "shares": shares, "avg": price, "cost": cost,
                "entry_ts": int(time.time()), "source": source, "last_price": price,
            }
        self.cash -= cost

    # ------------------------------------------------------------ decisions
    async def take_opp(self, client, opp, books_cache):
        """Execute one arb opportunity. Paper: instant fills at shown prices."""
        cost = opp["cost"]
        max_units = min(opp.get("max_size") or 0, self.cfg["max_per_trade"] / max(cost, 1e-9))
        units = math.floor(max_units)
        if units < 1:
            return
        live = self.cfg["mode"] == "live"
        if live and not self.broker.ready():
            self.last_error = f"live blocked: {self.broker.error}"
            self.last_action = "LIVE BLOCKED (no valid keys)"
            return
        for leg in opp["legs"]:
            depth = leg.get("depth") or 0
            if depth < units * 0.5:
                self.last_action = f"skip {opp['type']}: thin depth on {leg['outcome']}"
                return
        if live:
            order_ids = []
            for leg in opp["legs"]:
                try:
                    from py_clob_client.clob_types import OrderArgs, OrderType
                    from py_clob_client.order_builder.constants import BUY, SELL
                    side = BUY if leg["side"] == "BUY" else SELL
                    args = OrderArgs(price=leg["price"], size=float(units), side=side, token_id=leg["token_id"])
                    signed = await asyncio.to_thread(self.broker.client.create_order, args)
                    resp = await asyncio.to_thread(self.broker.client.post_order, signed, OrderType.GTC)
                    ok = resp.get("success") if isinstance(resp, dict) else False
                    oid = resp.get("orderID") if isinstance(resp, dict) else None
                    if not ok:
                        self.last_error = f"post failed: {resp}"
                        # cancel what we already posted
                        for o in order_ids:
                            try:
                                await asyncio.to_thread(self.broker.client.cancel, o)
                            except Exception:
                                pass
                        return
                    order_ids.append(oid)
                    self.open_orders[oid] = {
                        "oid": oid, "token": leg["token_id"], "side": leg["side"],
                        "price": leg["price"], "size": units, "posted_at": time.time(),
                        "cid": leg["condition_id"], "title": leg["label"], "outcome": leg["outcome"],
                        "opp": opp["type"],
                    }
                    self._log("ARB-LIVE", leg["label"], leg["outcome"], leg["side"],
                              leg["price"], units, units * leg["price"], "GTC posted", oid)
                except Exception as e:
                    self.last_error = f"live order error: {e!r}"
                    for o in order_ids:
                        try:
                            await asyncio.to_thread(self.broker.client.cancel, o)
                        except Exception:
                            pass
                    self.last_action = "live order failed, legs cancelled"
                    return
            self.stats["arbs_taken"] += 1
            self.opp_takes[opp["id"]] = self.opp_takes.get(opp["id"], 0) + 1
            self.last_action = f"posted LIVE {opp['type']} {opp['title'][:40]} (+{opp['edge_pct']}%)"
            return
        # paper fills
        for leg in opp["legs"]:
            self._add_position(leg["token_id"], leg["condition_id"], leg["label"], leg["outcome"],
                               units, leg["price"], "ARB")
            self._log("ARB", leg["label"], leg["outcome"], leg["side"],
                      leg["price"], units, units * leg["price"], f"{opp['type']} +{opp['edge_pct']}%")
        self.stats["arbs_taken"] += 1
        self.opp_takes[opp["id"]] = self.opp_takes.get(opp["id"], 0) + 1
        self.last_action = f"took {opp['type']} {opp['title'][:40]} (+{opp['edge_pct']}%, {units}u)"

    async def copy_wallets(self, client, wallets, books_cache):
        """Mirror recent fills of top-scored wallets."""
        if not wallets:
            return
        lookback = self.cfg["copy_lookback_min"] * 60
        now_ts = time.time()
        target = (self.cfg.get("copy_target") or "").strip().lower()
        if target:
            # Explicitly selected public wallet: the user owns this choice.
            candidates = [w for w in wallets if (w.get("address") or "").lower() == target]
        else:
            candidates = [w for w in wallets
                          if (w.get("est_edge") or 0) > 0 or (w.get("pnl") or 0) > 0]
            candidates.sort(key=lambda w: -w.get("score", 0))
        for w in candidates[:3]:
            if not self._can_trade():
                return
            try:
                r = await client.get(f"{DATA}/trades", params={"user": w["address"], "limit": 40})
                r.raise_for_status()
                trades = r.json()
            except Exception:
                continue
            last_mirror = self.wallet_mirrors.get(w["address"], 0)
            mirrored = 0
            for t in trades:
                ts = t.get("timestamp") or 0
                if ts < now_ts - lookback or ts <= last_mirror:
                    continue
                if mirrored >= 2:
                    break
                try:
                    p, s = float(t["price"]), float(t["size"])
                except Exception:
                    continue
                if t.get("side") != "BUY":
                    continue
                fill_price = min(0.99, round(p * (1 + self.cfg["copy_slippage"]), 2))
                size = s * self.cfg["copy_size_mult"]
                usd = size * fill_price
                if usd > self.cfg["copy_max_per_trade"] or usd > self.cash - self.cfg["min_cash_reserve"]:
                    size = min(self.cfg["copy_max_per_trade"],
                               max(0.0, self.cash - self.cfg["min_cash_reserve"])) / fill_price
                    usd = size * fill_price
                if size < 1:
                    continue
                title = t.get("title") or "market"
                self._add_position(t["asset"], t.get("conditionId"), title, t.get("outcome"),
                                   size, fill_price, "COPY")
                self._log("COPY", title, t.get("outcome"), "BUY", fill_price, size, usd,
                          f"mirrored {w.get('name') or w.get('pseudonym') or w['address'][:8]}")
                self.wallet_mirrors[w["address"]] = ts
                self.stats["copies_taken"] += 1
                mirrored += 1
                self.last_action = f"copied {w.get('name') or w.get('pseudonym') or w['address'][:8]}: {title[:36]}"

    async def reconcile_live(self, client):
        """Fill-check / cancel stale open orders (live mode)."""
        if not self.open_orders:
            return
        mine = []
        if self.broker.funder:
            try:
                r = await client.get(f"{DATA}/trades", params={"user": self.broker.funder, "limit": 100})
                r.raise_for_status()
                mine = r.json()
            except Exception:
                mine = []
        now_ts = time.time()
        for oid, o in list(self.open_orders.items()):
            filled = any(
                m.get("asset") == o["token"] and m.get("side") == o["side"]
                and abs((m.get("price") or 0) - o["price"]) <= 0.005
                and (m.get("timestamp") or 0) >= o["posted_at"] - 5
                for m in mine
            )
            if filled:
                self._add_position(o["token"], o["cid"], o["title"], o["outcome"],
                                   o["size"], o["price"], "ARB-LIVE")
                self._log("FILL", o["title"], o["outcome"], o["side"], o["price"], o["size"],
                          o["size"] * o["price"], "live GTC filled", oid)
                del self.open_orders[oid]
                self.last_action = f"live fill confirmed: {o['title'][:36]}"
            elif now_ts - o["posted_at"] > 90:
                try:
                    await asyncio.to_thread(self.broker.client.cancel, oid)
                    self.stats["cancels"] += 1
                    self._log("CANCEL", o["title"], o["outcome"], o["side"], o["price"], o["size"],
                              0, "unfilled 90s, cancelled", oid)
                    self.last_action = f"cancelled stale order {o['title'][:30]}"
                except Exception as e:
                    self.last_error = f"cancel failed: {e!r}"
                del self.open_orders[oid]

    async def check_resolutions(self, client):
        """Redeem positions whose markets have resolved."""
        pending = {}
        for token, p in self.positions.items():
            if p.get("checked_at", 0) and time.time() - p["checked_at"] < 120:
                continue
            pending[p["cid"]] = p
        if not pending:
            return
        for cid, p in list(pending.items()):
            try:
                r = await client.get(f"{GAMMA}/markets", params={"condition_id": cid})
                r.raise_for_status()
                ms = r.json()
                if not ms:
                    continue
                m = ms[0]
                p["checked_at"] = time.time()
                p["last_price"] = m.get("lastTradePrice") or p.get("last_price")
                if not m.get("closed"):
                    continue
                try:
                    prices = [float(x) for x in json.loads(m["outcomePrices"])]
                    outs = json.loads(m["outcomes"])
                except Exception:
                    continue
                winner_idx = max(range(len(prices)), key=lambda i: prices[i]) if prices else None
                if winner_idx is None:
                    continue
                won = outs[winner_idx] == p["outcome"]
                proceeds = p["shares"] * (1.0 if won else 0.0)
                pnl = proceeds - p["cost"]
                self.cash += proceeds
                self.stats["realized"] += pnl
                self.stats["redemptions"] += 1
                self._log("REDEEM", p["title"], p["outcome"], "SELL", 1.0 if won else 0.0,
                          p["shares"], proceeds, f"resolved {'WON' if won else 'lost'} pnl {pnl:+.2f}")
                del self.positions[token]
                self.last_action = f"redeemed {p['title'][:36]} ({'WON' if won else 'lost'} {pnl:+.2f})"
            except Exception:
                continue

    # ----------------------------------------------------------------- tick
    async def tick(self, client, app_state, wallets):
        if self.cfg["killed"] or not self.cfg["running"]:
            self.last_tick = now_iso()
            return
        t0 = time.time()
        books_cache = app_state.get("books_cache") or {}
        try:
            await self.check_resolutions(client)
            await self.reconcile_live(client)
            if self._can_trade():
                opps = [o for o in app_state.get("opps", {}).values()
                        if o["id"] in app_state.get("opps_current", set())
                        and o["edge_pct"] >= self.cfg["min_auto_edge_pct"]
                        and self.opp_takes.get(o["id"], 0) < self.cfg["max_takes_per_opp"]]
                opps.sort(key=lambda o: -o["edge_pct"])
                for o in opps[:2]:
                    if not self._can_trade():
                        break
                    await self.take_opp(client, o, books_cache)
                await self.copy_wallets(client, wallets, books_cache)
        except Exception as e:
            self.last_error = repr(e)
        self.last_tick = now_iso()
        self.save()

    # ---------------------------------------------------------------- status
    def status(self, books_cache=None):
        eq = self.equity(books_cache)
        up = self.upnl(books_cache)
        pos = []
        for token, p in self.positions.items():
            mark = self._mark(token, books_cache, p.get("last_price"))
            val = p["shares"] * mark
            pos.append({
                "token": token[:18] + "…", "title": p["title"], "outcome": p["outcome"],
                "shares": round(p["shares"], 1), "avg": round(p["avg"], 4),
                "mark": round(mark, 4), "value": round(val, 2),
                "upnl": round(val - p["cost"], 2),
                "source": p["source"], "entry_ts": p["entry_ts"],
            })
        pos.sort(key=lambda x: -x["value"])
        return {
            "cfg": self.cfg,
            "cash": round(self.cash, 2),
            "equity": round(eq, 2),
            "upnl": round(up, 2),
            "realized": round(self.stats["realized"], 2),
            "pnl_total": round(eq - self.initial, 2),
            "pnl_pct": round((eq - self.initial) / self.initial * 100, 3),
            "initial": self.initial,
            "positions": pos,
            "trades": self.trades[:80],
            "stats": {**self.stats, "day_key": self._day_key()},
            "last_tick": self.last_tick,
            "last_action": self.last_action,
            "last_error": self.last_error,
            "open_orders": len(self.open_orders),
            "live": {
                "mode": self.cfg["mode"],
                "ready": self.cfg["mode"] != "live" or self.broker.ready(),
                "broker_error": self.broker.error if self.cfg["mode"] == "live" else None,
                "keys_file": "live_keys.json" ,
            },
        }

    def apply_config(self, data):
        allowed = {
            "running": bool, "killed": bool, "mode": str,
            "max_per_trade": float, "copy_max_per_trade": float,
            "min_auto_edge_pct": float, "copy_size_mult": float, "copy_slippage": float,
            "max_open_positions": int, "min_cash_reserve": float, "max_daily_trades": int,
            "copy_lookback_min": int, "copy_target": str,
        }
        for k, typ in allowed.items():
            if k in data:
                try:
                    v = typ(data[k]) if typ is not bool else bool(data[k])
                    if k == "mode" and v not in ("paper", "live"):
                        continue
                    if typ in (int, float) and v < 0:
                        continue
                    self.cfg[k] = v
                except Exception:
                    continue
        if data.get("mode") == "live":
            self.broker.load()
        self.save()

    def reset_paper(self):
        self.cash = self.cfg["initial_capital"]
        self.initial = self.cfg["initial_capital"]
        self.positions = {}
        self.trades = []
        self.wallet_mirrors = {}
        self.opp_takes = {}
        self.stats = {"realized": 0.0, "trades_today": 0, "day_key": "",
                      "arbs_taken": 0, "copies_taken": 0, "redemptions": 0, "cancels": 0}
        self.last_action = "paper account reset"
        self.save()

    def set_initial_capital(self, v):
        try:
            v = float(v)
            if 100 <= v <= 1_000_000:
                if not self.positions:
                    self.cash = v
                self.initial = v
                self.cfg["initial_capital"] = v
                self.save()
        except Exception:
            pass
