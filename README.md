# Polymarket Arb + Smart-Money Monitor

Live dashboard that scans Polymarket for arbitrage / mispriced markets,
identifies the wallets capturing those gaps, and turns their trades into
copy-trade tickets.

## What it does

**Scanner (every N seconds, default 20s)**
1. Fetches the top-N most active markets (default 300) from the Gamma API.
2. Pulls live CLOB order books in batch (`POST /books`).
3. Detects four opportunity types:

   | Type | Signal | Why it's riskless (gross) |
   |---|---|---|
   | `COMPLEMENT` | best ask(YES) + best ask(NO) < $1 | Buy both sides → exactly one pays $1 at resolution |
   | `MINT` | best bid(YES) + best bid(NO) > $1 | Mint a pair for $1 (split), sell both legs |
   | `EVENT_YES` | mutually-exclusive event, Σ ask(YES) < $1 | Buy YES on every outcome → exactly one wins |
   | `EVENT_NO` | mutually-exclusive event, Σ ask(NO) < N−1 | Buy NO on every outcome → N−1 must lose, each pays $1 |

   Edges below `fee_buffer + min_edge` are discarded (default $0.002 + $0.005 per $1 payout).
4. **Value Watch** flags top-volume markets with momentum (±5% 24h), cheap tails
   (ask ≤ 10¢ / ≥ 90¢ with real liquidity), or stale wide spreads — the raw
   mispricing that arbs feed on.

**Smart-money detector**
- Ingests the global trade tape (`data-api /trades`) every 12s.
- Matches fills to the legs of every open (or ≤15-min-old) opportunity.
- A wallet earns score for: buying the *undervalued* leg below the reference
  price, **locked pairs** (buying both sides for < $1 within 5 min → guaranteed
  profit), notional, plus historical PnL enrichment.
- Top wallets are enriched with positions PnL, portfolio value and PnL history
  (sparkline), and cross-referenced against the 1d/7d PnL leaderboards.

**Copy Desk**
- Mirrors a wallet's recent 48h fills into suggested orders (limit = their
  price × (1+slippage), size × multiplier).
- Export a ready-to-run `py-clob-client` script, or open each market on
  polymarket.com and copy manually.

## Autopilot (runs itself, zero input)

The `⚡ Autopilot` tab (first tab) is a self-trading loop that ticks every 20s
and, on its own:

1. **Takes live arb gaps** above your edge threshold (default 0.15%), sized by
   book depth and your per-trade cap, up to 3 takes per opportunity.
2. **Mirrors the top smart-money wallets'** fresh fills (their price + your
   slippage, × your size fraction), 2 fills per wallet per tick max.
3. **Mark-to-marks** every open position off the live books.
4. **Redeems** positions automatically the moment their market resolves
   (winner pays $1, loser $0) and books realized PnL.
5. **Live mode only:** posts GTC orders via `py-clob-client`, confirms fills
   from the trade tape, auto-cancels any leg unfilled after 90s (and cancels
   sibling legs if one fails).

**Risk manager** (all in the tab): per-trade $ cap, per-copy $ cap, max open
positions, min cash reserve, daily trade cap, and a hard **KILL SWITCH** that
halts all automation instantly. State (cash, positions, trades, config)
persists to `autopilot_state.json` — it survives restarts and sandbox resets.

**Paper mode (default):** starts with **A$1,000** in virtual capital. The
paper account balance, equity, and P&L are shown in AUD; market prices and
trade-log notionals remain in Polymarket's native USD quote units. Paper mode
does not fetch an FX rate or use real funds — it is for strategy testing only.

**Going live (your call, explicitly):**
```json
// /home/user/polymarket-arb/live_keys.json
{ "pk": "0x<your private key>", "funder": "0x<your Polymarket proxy address>" }
```
then flip Mode → LIVE in the tab (it asks for confirmation). Orders post as
GTC at the detected prices. **Use a dedicated burner wallet holding only the
USDC you are willing to lose** — the key file lives in this workspace. If no
valid keys are present, live mode is hard-blocked and it simply logs
`LIVE BLOCKED` instead of trading.

Honest caveats: paper fills assume you get the shown price with zero
slippage; real fills will be worse on size. Gaps are small and capacity-
limited; the bot's realistic output is steady small wins from event-level
arbs plus whatever its copy targets do. It does not manage SELL exits on
copy positions (they ride to resolution). Nothing here is financial advice.

## Dashboard authentication and wallet setup

The dashboard now requires a signed login session. Change `AUTH_USERNAME`,
`AUTH_PASSWORD`, and `AUTH_SESSION_SECRET` in the authentication block near
the top of `app.py`, then restart the service. Do not leave the placeholder
password in production. Set `AUTH_COOKIE_SECURE = True` when the dashboard is
served only through HTTPS.

The **Wallet Setup** tab accepts a public `0x...` address to mirror and starts
the paper copy loop automatically. A public address is only an observation
identity; it cannot authorize trading. The browser never accepts a private
key. Real execution still requires the user's own server-side `live_keys.json`
and an explicit switch to LIVE. Put the dashboard behind HTTPS/authentication
and do not expose port 8000 directly.

## Run

```bash
pip install -r requirements.txt
python app.py            # serves http://0.0.0.0:8000
```

No keys, no wallet, no trading — public read-only endpoints only
(Gamma, CLOB, Data API, Leaderboard, PnL API).

## API

| Endpoint | Description |
|---|---|
| `GET /` | dashboard |
| `GET /api/state` | scanner status + config |
| `GET /api/opps` | current + recent opportunities (with legs, token ids, depth) |
| `GET /api/wallets` | scored wallet table |
| `GET /api/wallet/{addr}` | detail + recent fills + PnL series |
| `GET /api/valuewatch` | undervalued/moving markets |
| `GET /api/top` | 1d/7d PnL leaderboards |
| `POST /api/watch` `{address}` | force-track a wallet |
| `POST /api/config` | tune scanner (min edge, buffer, interval, …) |
| `GET /api/copy?wallet=&n=&slippage=&size_mult=` | mirror-order ticket + python script |
| `GET /api/export-opp?oid=` | python script for an arb ticket |
| `GET /api/autopilot` | autopilot status, account, positions, trade log |
| `POST /api/autopilot/config` | tune autopilot (mode, caps, edge threshold, …) |
| `POST /api/autopilot/setup` | set a public copy target and start paper automation |
| `POST /api/autopilot/action` | `{action: kill\|resume\|start\|stop\|reset_paper}` |
| `POST /api/auth/login` | create an authenticated dashboard session |
| `POST /api/auth/logout` | end the session |

## Going fully automated

The exported script posts GTC orders via `py-clob-client` with **your** key,
run locally:

```bash
pip install py-clob-client
export POLYMARKET_PK=0x...            # your wallet key
export POLYMARKET_FUNDER=0x...        # your Polymarket proxy address (optional)
python copy_orders.py
```

You can wrap it: watch `/api/opps` or `/api/copy?wallet=...` from cron/a script
and fire orders when edge exceeds your threshold. Keep slippage + fees in mind,
and size small until you've watched a gap through to resolution.

## Honest warnings

- Genuine cross-side gaps are usually eaten by colocated bots in <1s; what
  survives on the tape is mostly stale quotes, illiquid tails, and event-level
  sums — real but small, and capacity-limited (see "depth").
- "Edge" is **gross**: Polymarket has zero fee on most markets but some
  markets have `feesEnabled` (shown per leg), plus slippage and partial fills.
- Copy-trading inherits the wallet's mistakes and latency disadvantage.
  This is a research/execution aid, not financial advice.
- Never store your private key in this monitor — the copy path is
  deliberately manual or locally-run.
