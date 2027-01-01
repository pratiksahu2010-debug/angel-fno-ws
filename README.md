# Angel One F&O CALL/PUT signal bot (5-minute, 100 futures, Render Free)

Signals only; it places no orders. **Not yet verified against the live Angel One API, and the
strategy has not been backtested.** Paper-trade it first.

## Deploy
1. Push to GitHub, then Render → New → Blueprint (`render.yaml`, Free plan). Run one instance.
2. Set: ANGEL_API_KEY, ANGEL_CLIENT_CODE, ANGEL_PASSWORD (PIN), ANGEL_TOTP_SECRET (base32 secret),
   TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID.
3. Add an external monitor (UptimeRobot or cron-job.org) on `https://<app>.onrender.com/ping`
   every 5-10 minutes. The built-in self-ping cannot wake a service that is already asleep.

## Data flow
Angel socket (QUOTE) → `feed` → `candles` (5m) → `strategy` + `indicators` → `telegram`.
At start, 10 days of 5m history warms the indicators (about 2-3 minutes for 100 contracts).
After a disconnect or restart, unconfirmed candles are re-read from history; that symbol gives no
entry until its gap is filled.

## Rules (closed candles only)
CALL: EMA9>EMA21, close>VWAP, +DI>-DI, RSI 55-72, ADX≥20 and rising, close within 1.2 ATR of EMA9.
PUT: the mirror image with RSI 28-45. Fires only on the candle where the setup first appears.
P2 additionally requires the entry candle to:
- Have a directional real body at least 55% of its full high-low range.
- Have an opposing wick no larger than 50% of the real body (upper wick for CALL, lower wick for PUT).
- Close in the directional outer quarter (top 25% for CALL, bottom 25% for PUT).
Malformed/zero-range candles fail closed and cannot create entries. These filters apply only to the
new entry candle; they do not alter the candle history, indicators, exit management, or existing
technical setup transition logic.

P2 defaults are configurable with `ENTRY_MIN_BODY_RATIO`,
`ENTRY_MAX_OPPOSING_WICK_TO_BODY`, and `ENTRY_CLOSE_POSITION`. Body and close-position thresholds are fractions of range; wick-to-body is a ratio of wick size to real-body size.

P3 volume confirmation compares the current closed 5-minute candle with the previous 20
closed candles of the same instrument (the current candle is never part of its own baseline):
- Below 0.70x relative volume: reject for very weak participation.
- 0.70-0.99x: weak, allow.
- 1.00-1.29x: normal, allow.
- 1.30-1.49x: good; add a small ranking bonus.
- 1.50-1.99x: strong; add a stronger ranking bonus.
- 2.00x or higher: very high; bonus is capped and volume alone does not create a signal.
Three strictly increasing latest candle volumes add a small ranking bonus. ADX remains the
primary dispatch rank; volume score breaks ADX ties. Missing/invalid baseline volume fails
closed rather than being treated as zero. Configure with `VOLUME_LOOKBACK_BARS`,
`VOLUME_MIN_RELATIVE`, `VOLUME_GOOD_RELATIVE`, `VOLUME_STRONG_RELATIVE`, and
`VOLUME_VERY_HIGH_RELATIVE`.
Entries 09:30-14:45, max 5 per candle. After the first eligible candidate from a finalized 5-minute candle arrives, the bot collects more candidates with that exact candle identity for a fixed 2-second window, then ranks the group by P5 quality score (ADX and P3 volume score break ties). Candidates arriving after the batch deadline expire; old candidates and different candle identities are never mixed. This only improves selection within the alert cap and does not change signal qualification or guarantee better trades.

Exit: hybrid ATR/swing stop (checked on every tick), trailing 2 ATR, close across EMA21, EMA or DI cross back,
no profit after 60 min, or 15:15. Prices are **futures** prices; choose the option strike yourself.

## Endpoints and commands
- `/ping`: HTTP 204, empty; no Telegram reply.
- `/health`: `{"ok": true}` or `{"errors": [...]}` (HTTP and Telegram command).
- `/symbols`: per-underlying live coverage for all 100 configured symbols, including contract mapping, subscription, history warm-up, recent ticks, evaluation count, and the last finalized 5-minute candle evaluated. `evaluated` means the strategy processed that symbol's finalized candle; it does not mean a trade signal was found. During market hours, unresolved, missing/stale feed, warming, or delayed evaluation states are shown separately. Outside market hours symbols report `market_closed`.
- A problem lasting 3 minutes is pushed to Telegram, and again when it clears.

## Signal and delivery deduplication
- Entry identity is the underlying NSE symbol + direction + finalized 5-minute candle start. A replay
  of that same setup is suppressed; a later candle remains eligible after the prior trade closes.
- An active-trade guard prevents overlapping entries for one contract. It does not create a permanent
  symbol/direction lock or add a new cooldown.
- Accepted entries, active trades, tightened stops and Telegram outbox rows are committed atomically.
  Exit notification keys are tied to the accepted entry, so repeated exit handling cannot enqueue duplicates.
- **Production: set `DATABASE_URL` in Render to the Neon pooled PostgreSQL connection string**
  (hostname contains `-pooler`). Keep it as a secret; never commit it. The app creates/updates its
  required tables and indexes at startup. The direct Neon URL is for administration/migrations, not
  the bot's normal runtime connection.
- Without `DATABASE_URL`, SQLite is used only as a local-development fallback. Do not run production
  on ephemeral Render SQLite storage.
- Database calls run in worker threads so PostgreSQL network latency does not block tick/candle
  processing. If durable entry reservation fails, the bot refuses new entries; existing positions
  continue to be monitored in memory. Do not add a second SQLite fallback while Neon is configured.
- Telegram has no sendMessage idempotency key. If a request times out after submission, the ledger
  marks delivery as unknown and does not blindly retry it; this avoids duplicate alerts but an alert
  with an ambiguous outcome may need manual checking.
- The holiday file covers 2027; add each new year and special sessions.
- The symbol list is `config/universe.txt` (exactly 100). F&O membership and names change; `/health`
  lists any that no longer resolve.

## Test
`pip install -r requirements-dev.txt && ruff check . && pytest -q`


P4 market-regime filter uses the last 6 finalized 5-minute closes. It calculates directional
efficiency (net close movement divided by total absolute close movement) and EMA9/EMA21
separation normalized by ATR. It rejects only clearly sideways conditions where BOTH
efficiency is below 0.20 and EMA separation is below 0.15 ATR. Mixed conditions are allowed;
a trending classification is informational and requires efficiency >= 0.35 and EMA separation
>= 0.20 ATR. P4 does not replace the existing ADX/setup direction checks. Telegram entry
alerts show the regime measurements. Configure with `REGIME_LOOKBACK_BARS`,
`REGIME_SIDEWAYS_EFFICIENCY_MAX`, `REGIME_SIDEWAYS_EMA_GAP_ATR_MAX`,
`REGIME_TRENDING_EFFICIENCY_MIN`, and `REGIME_TRENDING_EMA_GAP_ATR_MIN`.


P5 assigns each already-valid entry a transparent 0-10 quality score and uses it as the
primary dispatch priority when the per-candle signal cap is reached. The score never rejects
a setup or changes P1-P4 entry/exit eligibility. Maximum component weights: trend strength
2.5, entry candle quality 2.0, relative volume 1.5, market regime 1.5, EMA9 entry extension
1.0, and stop distance 1.5. ADX and P3 volume score break equal-score ties. Telegram shows
the score out of 10. The score is a ranking heuristic, not a probability of profit.


P6 dispatch batching uses a fixed 2-second collection window starting when the first eligible candidate for a finalized candle arrives (the candle engine has its own finalization grace period). Candidates are grouped by the exact 5-minute candle start, ranked only within that group, and dispatched once the window ends. Candidates arriving at or after the batch deadline are counted as stale and discarded; old candidates are also expired, and a late candidate cannot reopen a batch or be mixed into a later candle. Dispatch batches more than 2 seconds overdue are discarded. The existing per-candle alert cap, active-trade guard, and ledger deduplication remain in force.


## Neon PostgreSQL analytics
Neon stores:
- `signals`, `active_trades`, and `deliveries`: atomic entry reservation, active-position recovery,
  monotonic trailing-stop persistence, and duplicate-safe Telegram outbox delivery.
- `trade_history`: completed trade side, entry, stop at exit, exit price, reason, points and holding time.
  These are observed/estimated futures prices, not broker-confirmed fills.
- `symbol_evaluations`: one upsert per token and finalized 5-minute candle, with outcome, strategy
  counter/rejection reason summary, quality score, ADX and RVOL where available. Raw WebSocket ticks
  are never written to PostgreSQL.
- `health_events`: feed disconnect/resubscribe/server events for operational diagnosis.
- `/analytics`: read-only summary of accepted signals, closed-trade win/loss rate,
  average/net futures points, finalized evaluations and the most common evaluation/rejection
  counter summaries. It is diagnostic history, not a profitability guarantee.

The Free Neon compute may suspend after inactivity, so the first database operation after a quiet
period can be slower. Entry reservation is fail-closed if it cannot complete. Validate cold-start
latency and database health before relying on live alerts. This integration does not automatically
copy any old SQLite ledger rows into Neon; take a backup and migrate historical records separately
if an existing persistent SQLite file contains data you need.
