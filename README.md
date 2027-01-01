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
Entries 09:30-14:45, max 5 per candle (highest ADX first).

Exit: stop 1.5 ATR (checked on every tick), trailing 2 ATR, close across EMA21, EMA or DI cross back,
no profit after 60 min, or 15:15. Prices are **futures** prices; choose the option strike yourself.

## Endpoints and commands
- `/ping`: HTTP 204, empty; no Telegram reply.
- `/health`: `{"ok": true}` or `{"errors": [...]}` (HTTP and Telegram command).
- A problem lasting 3 minutes is pushed to Telegram, and again when it clears.

## Limits
- State is in memory. A restart forgets open trades, so no EXIT will follow for them, and may
  repeat a signal from the latest candle.
- The holiday file covers 2027; add each new year and special sessions.
- The symbol list is `config/universe.txt` (exactly 100). F&O membership and names change; `/health`
  lists any that no longer resolve.

## Test
`pip install -r requirements-dev.txt && ruff check . && pytest -q`
