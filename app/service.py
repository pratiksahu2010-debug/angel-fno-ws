"""socket -> feed -> candle engine -> strategy -> Telegram, with history warm-up and gap repair."""
from __future__ import annotations

import asyncio
import logging
from collections import Counter
from datetime import datetime, timedelta

from . import protocol
from .broker import AuthError, Broker
from .candles import FINALIZED, REPAIR_PENDING, CandleEngine
from .clock import BUCKET, Calendar, Clock
from .feed import Feed
from .instruments import load_universe, parse_futures, resolve, tradingview_url
from .ledger import SignalLedger
from .strategy import Exit, Signal, Strategy, Trade
from .telegram import Telegram

log = logging.getLogger("service")
WARMUP_DAYS = 10  # calendar days of history, enough to settle Wilder smoothing
CANDIDATE_COLLECTION_WINDOW = timedelta(seconds=2)
MAX_DISPATCH_LATENESS = timedelta(seconds=2)


class Service:
    def __init__(self, cfg, clock=None, broker=None, telegram=None, ws_url=protocol.URL):
        self.cfg = cfg
        self.clock = clock or Clock()
        self.cal = Calendar(cfg.calendar_file, cfg.session_open, cfg.session_close)
        self.broker = broker or Broker(cfg, self.clock)
        self.engine = CandleEngine(self.cal, cfg.grace_s)
        self.strategy = Strategy(cfg)
        self.ledger = SignalLedger(cfg.ledger_path, cfg.database_url)
        self.db_error: str | None = None
        self.db_semaphore = asyncio.Semaphore(3)
        self.telegram = telegram or Telegram(cfg.telegram_bot_token, cfg.telegram_chat_id, self.health_text, ledger=self.ledger)
        self.feed = Feed(cfg, self.broker, self.clock, self.cal, self.engine,
                         self.on_candles, self.event, ws_url)
        self.universe: list[str] = []
        self.contracts: dict = {}
        self.names: dict = {}  # token -> Contract
        self.mapping_errors: dict = {}
        self.mapping_at: datetime | None = None
        self.config_errors: list[str] = []
        self.warmed: set[str] = set()
        self.evaluation: dict[str, dict] = {}  # token -> last live finalized candle evaluation
        self.pending: dict[str, dict] = {}  # token -> {bar start: attempts}
        self.retry_at: dict[str, datetime] = {}
        self.candidate_batches: dict[datetime, list[Signal]] = {}
        self.candidate_deadlines: dict[datetime, datetime] = {}
        self.sealed_candidate_bars: set[datetime] = set()
        self.sent_per_bar: Counter = Counter()
        self.stats: Counter = Counter()
        self.history_error: str | None = None
        self.day = self.clock.now().date()  # preserve any restored same-session active trade
        self.started = self.clock.time()

    def event(self, kind: str, detail: str):
        log.info("%s: %s", kind, detail)
        try:
            asyncio.get_running_loop().create_task(
                self._db_call(self.ledger.record_health_event, "feed", kind, detail))
        except RuntimeError:
            pass

    # ---- data flow -------------------------------------------------------
    def eligible(self, token: str, start: datetime) -> bool:
        """No entry while today's series has a hole that history has not yet filled."""
        return token in self.warmed and not any(
            s.date() == start.date() and s <= start for s in self.pending.get(token, ()))

    def on_bars(self, token: str, bars: list, live: bool = False):
        """bars = [(start, (o, h, l, c, volume))] in paise."""
        items = [(s, (o / 100, h / 100, low / 100, c / 100, v)) for s, (o, h, low, c, v) in bars]
        newest = max(s for s, _ in items)
        prior_trade = self.strategy.trades.get(token)
        prior_stop = prior_trade.stop if prior_trade else None
        before = self.strategy.stats.copy()
        result = self.strategy.add(token, items, self.clock.now(), self.eligible(token, newest))
        if live:
            state = self.evaluation.setdefault(token, {"count": 0})
            state["count"] += 1
            state["bar_start"] = newest.isoformat()
            state["evaluated_at"] = self.clock.now().isoformat()
            delta = {k: self.strategy.stats[k] - before[k] for k in self.strategy.stats
                     if self.strategy.stats[k] > before[k]}
            reason = ", ".join(f"{k}:{v}" for k, v in delta.items()) or (
                "signal_accepted" if isinstance(result, Signal) else "no_signal_or_setup_not_ready")
            contract = self.names.get(token)
            asyncio.create_task(self._persist_evaluation(
                contract.underlying if contract else token, token, newest.isoformat(),
                self.clock.now().isoformat(), "signal" if isinstance(result, Signal) else
                "exit" if result else "evaluated", reason,
                result.quality_score if isinstance(result, Signal) else None,
                result.snap.adx if isinstance(result, Signal) else None,
                result.relative_volume if isinstance(result, Signal) else None))
        if isinstance(result, Signal):
            self.queue_candidate(result)
        elif result:
            asyncio.create_task(self._send_exit(result))
        else:
            active = self.strategy.trades.get(token)
            if active and prior_stop is not None and active.stop != prior_stop:
                asyncio.create_task(self._persist_stop(token, active.side, active.stop))

    def on_candles(self, candles):
        for c in candles:
            if c.state == FINALIZED:
                self.pending.get(c.token, {}).pop(c.start, None)
                self.on_bars(c.token, [(c.start, (c.open, c.high, c.low, c.close, c.volume))], live=True)
            elif c.state == REPAIR_PENDING:
                self.pending.setdefault(c.token, {}).setdefault(c.start, 0)

    def queue_candidate(self, signal: Signal):
        """Collect candidates for 2s from the first finalized candidate of this candle."""
        bar = signal.snap.start
        now = self.clock.now()
        # A completed batch is immutable; late arrivals cannot reopen it.
        if bar in self.sealed_candidate_bars:
            self.stats["signals_stale_candidate_expired"] += 1
            return
        # CandleEngine waits for its grace period before FINALIZED is emitted.
        max_age = timedelta(seconds=self.cfg.grace_s + self.cfg.tick_s + 2.0)
        if now > bar + BUCKET + max_age:
            self.stats["signals_stale_candidate_expired"] += 1
            return
        deadline = self.candidate_deadlines.setdefault(
            bar, now + CANDIDATE_COLLECTION_WINDOW)
        if now >= deadline:
            self.stats["signals_stale_candidate_expired"] += 1
            return
        self.candidate_batches.setdefault(bar, []).append(signal)

    async def _db_call(self, method, *args):
        async with self.db_semaphore:
            try:
                result = await asyncio.to_thread(method, *args)
                self.db_error = None
                return result
            except Exception as exc:
                self.db_error = f"{type(exc).__name__}: {exc}"
                log.exception("database operation failed")
                return None

    async def _persist_evaluation(self, *args):
        await self._db_call(self.ledger.record_evaluation, *args)

    async def _persist_stop(self, *args):
        result = await self._db_call(self.ledger.update_stop, *args)
        if result is False:
            self.db_error = self.db_error or "trailing stop update was not persisted"

    async def dispatch(self):
        """Rank each exact candle group after its 2s collection window."""
        now = self.clock.now()
        ready_bars = sorted(
            bar for bar, deadline in self.candidate_deadlines.items() if now >= deadline
        )
        for bar in ready_bars:
            deadline = self.candidate_deadlines.pop(bar)
            candidates = self.candidate_batches.pop(bar, [])
            self.sealed_candidate_bars.add(bar)
            if now > deadline + MAX_DISPATCH_LATENESS:
                self.stats["signals_stale_batch_expired"] += len(candidates)
                continue
            batch = [s for s in candidates if s.snap.start == bar]
            self.stats["signals_candle_identity_mismatch"] += len(candidates) - len(batch)
            # P5 score is primary; ADX and P3 volume score break ties.
            batch.sort(key=lambda s: (-s.quality_score, -s.snap.adx, -s.volume_score))
            for s in batch:
                if self.sent_per_bar[bar] >= self.cfg.max_signals_per_bar:
                    self.stats["signals_capped"] += 1
                    continue
                if s.token in self.strategy.trades:
                    self.stats["signals_active_trade_blocked"] += 1
                    continue
                c, x = self.names[s.token], s.snap
                icon, opt = ("🟢", "CE") if s.side == "CALL" else ("🔴", "PE")
                message = (
                    f"{icon} {s.side} ({opt}) {c.underlying}\n"
                    f"Fut {c.symbol}: {s.price:.2f}\nStop (fut): {s.stop:.2f}\n"
                    f"EMA9/21 {x.ema9:.2f}/{x.ema21:.2f} | VWAP {x.vwap:.2f}\n"
                    f"RSI {x.rsi:.0f} | ADX {x.adx:.0f} | +DI {x.pdi:.0f} -DI {x.mdi:.0f}\n"
                    f"Volume RVOL {s.relative_volume:.2f}x ({s.volume_classification})\n"
                    f"Volume trend: {'increasing' if s.volume_increasing else 'not increasing'}\n"
                    f"Market regime: {s.market_regime} | Efficiency {s.trend_efficiency:.2f} | EMA gap {s.ema_gap_atr:.2f} ATR\n"
                    f"Quality score: {s.quality_score:.1f}/10\n"
                    f"5m candle closed {(bar + BUCKET):%H:%M}\n"
                    f"📊 TradingView: {tradingview_url(c.underlying)}")
                try:
                    delivery_key = await asyncio.to_thread(
                        self.ledger.reserve_entry, s, now, message, 300, c.underlying)
                    self.db_error = None
                except Exception as exc:
                    self.db_error = f"{type(exc).__name__}: {exc}"
                    self.stats["signals_database_blocked"] += 1
                    log.exception("entry reservation failed; refusing new entry")
                    continue
                if delivery_key is None:
                    self.stats["signals_duplicate_or_active"] += 1
                    continue
                self.sent_per_bar[bar] += 1
                self.strategy.open(s, now)
                self.telegram.send(message, key=delivery_key)

    async def _send_exit(self, e: Exit):
        c = self.names.get(e.token)
        message = (f"⚪ EXIT {e.side} {c.underlying if c else e.token} @ {e.price:.2f}\n"
                   f"Reason: {e.reason}\n")
        if e.stop_trigger is not None:
            slippage = e.adverse_slippage or 0.0
            message += (f"Stop trigger: {e.stop_trigger:.2f}\n"
                        f"Adverse slippage: {slippage:+.2f} pts\n")
        message += (f"Exit source: {e.exit_source}\n"
                    f"Fut points: {e.points:+.2f} in {e.minutes} min\n"
                    "Price is observed/estimated, not a confirmed broker fill.")
        try:
            delivery_key = await asyncio.to_thread(
                self.ledger.close_trade, e.token, message, 1800, e.price, e.reason,
                self.clock.now().isoformat(), e.points, e.minutes)
            self.db_error = None
        except Exception as exc:
            self.db_error = f"{type(exc).__name__}: {exc}"
            log.exception("exit persistence failed; sending best-effort Telegram alert")
            self.telegram.send(message, ttl=1800)
            return
        if delivery_key is None:
            delivery_key = f"exit:{e.token}:{e.side}:{e.entry:.4f}:{e.reason}"
        self.telegram.send(message, ttl=1800, key=delivery_key)

    async def candle_loop(self):
        while True:
            now = self.clock.now()
            if now.date() != self.day:
                self.day = now.date()
                self.strategy.new_day()
                await asyncio.to_thread(self.ledger.active_trades, now.date())
                self.sent_per_bar.clear()
                self.pending.clear()
                self.candidate_batches.clear()
                self.candidate_deadlines.clear()
                self.sealed_candidate_bars.clear()
            self.feed.drain()  # apply queued ticks before closing a bucket
            self.on_candles(self.engine.flush(now, self.feed.last_packet * 1000))
            await self.dispatch()
            if self.feed.in_session():
                for token in list(self.strategy.trades):
                    sub = self.feed.subs.get(token)
                    if sub and sub.ltp and sub.received:
                        if e := self.strategy.on_price(token, sub.ltp / 100, now):
                            asyncio.create_task(self._send_exit(e))
            await asyncio.sleep(self.cfg.tick_s)

    # ---- history: warm-up and repair --------------------------------------
    def _complete(self, bars: dict) -> list:
        now = self.clock.now()
        return sorted((s, b) for s, b in bars.items() if s + BUCKET <= now
                      and self.cfg.session_open <= f"{s:%H:%M}" < self.cfg.session_close)

    async def load(self, token: str):
        """Warm up a new contract, or re-read the buckets the live feed could not confirm."""
        now = self.clock.now()
        warm = token not in self.warmed
        holes = {s: n for s, n in self.pending.get(token, {}).items()
                 if now >= s + BUCKET + timedelta(seconds=self.cfg.history_lag_s)}
        if not warm and not holes:
            return
        start = now - timedelta(days=WARMUP_DAYS) if warm else min(holes)
        bars = self._complete(await self.broker.candles(token, start, now))
        if warm and not bars:
            raise RuntimeError("history returned no candles")
        for s, b in bars:
            if s.date() == now.date():
                self.engine.mark_done(token, s)
        for s, _ in bars:
            self.pending.get(token, {}).pop(s, None)
        self.warmed.add(token)
        if bars:
            self.on_bars(token, bars)
        left = self.pending.get(token, {})
        for s in holes:
            if s in left:
                left[s] += 1
                if left[s] >= 3:  # genuinely no trade in that bucket
                    del left[s]

    async def history_loop(self):
        while True:
            now = self.clock.now()
            for token in list(self.names):
                if self.retry_at.get(token, now) > self.clock.now():
                    continue
                if token in self.warmed and not self.pending.get(token):
                    continue
                try:
                    await self.load(token)
                    self.history_error = None
                    self.retry_at[token] = self.clock.now() + timedelta(seconds=30)
                except AuthError as e:
                    self.history_error = str(e)
                    await asyncio.sleep(900 if self.broker.failures >= 3 else 30)
                except Exception as e:
                    self.history_error = self.broker.redact(f"{type(e).__name__}: {e}")
                    self.retry_at[token] = self.clock.now() + timedelta(seconds=60)
            await asyncio.sleep(max(self.cfg.tick_s, 2))

    # ---- instruments -------------------------------------------------------
    async def refresh_mapping(self):
        today = self.clock.now().date()
        rows = await asyncio.to_thread(parse_futures, await self.broker.master())
        found, errors = resolve(rows, self.universe, today, self.cfg.rollover_days)
        if not found:
            raise ValueError("instrument master resolved no contracts")
        self.contracts, self.mapping_errors = found, errors
        self.names = {c.token: c for c in found.values()}
        for c in found.values():
            self.engine.register(c.token, c.underlying, c.symbol, c.expiry)
        tokens = set(self.names)
        self.engine.retain(tokens)
        self.strategy.retain(tokens)
        await asyncio.to_thread(self.ledger.retain, tokens)
        self.warmed &= tokens
        self.feed.set_tokens(list(self.names))
        self.mapping_at = self.clock.now()

    async def mapping_loop(self):
        while True:
            now = self.clock.now()
            cut = now.replace(hour=8, minute=30, second=0, microsecond=0)
            stale = now >= cut and (self.mapping_at is None or self.mapping_at < cut)
            if not self.contracts or (stale and not self.feed.in_session()):
                try:
                    await self.refresh_mapping()
                except Exception as e:
                    self.history_error = self.broker.redact(f"contract list: {type(e).__name__}: {e}")
                    await asyncio.sleep(120)
            await asyncio.sleep(max(self.cfg.tick_s, 30) if self.contracts else self.cfg.tick_s)

    # ---- health ------------------------------------------------------------
    def errors(self) -> list[str]:
        out = list(self.config_errors)
        if out:
            return out
        f, now = self.feed, self.clock.now()
        if now.year not in self.cal.years:
            out.append(f"no NSE holiday calendar for {now.year}")
        if self.broker.failures:
            out.append(f"Angel One login: {self.broker.last_error}")
        if self.mapping_errors:
            out.append("unresolved symbols: " + "; ".join(
                f"{name}: {self.mapping_errors[name]}" for name in sorted(self.mapping_errors)))
        if self.history_error:
            out.append(f"history: {self.history_error}")
        late = self.clock.time() - self.started > 600
        if late and len(self.warmed) < len(self.names or self.universe):
            out.append(f"warm-up incomplete: {len(self.warmed)}/{len(self.universe)}")
        if f.in_session():
            if f.state != "HEALTHY":
                out.append(f"websocket {f.state}: {f.last_error or 'waiting for data'}")
            bad = set(f.missing()) | set(f.stale())
            if bad:
                names = sorted(self.names[t].underlying for t in bad if t in self.names)
                out.append(f"no fresh ticks ({len(names)}): {', '.join(names[:10])}")
        if self.telegram.error:
            out.append(f"telegram: {self.telegram.error}")
        if self.db_error:
            out.append(f"database: {self.db_error}")
        if self.stats["worker_restarts"]:
            out.append(f"worker restarts: {self.stats['worker_restarts']}")
        return out


    def symbol_status(self) -> dict:
        """Per-underlying visibility: mapping, warm-up, live feed and last strategy evaluation."""
        now = self.clock.now()
        in_session = self.feed.in_session()
        by_underlying = {c.underlying: (token, c) for token, c in self.names.items()}
        symbols = []
        counts: Counter = Counter()
        stale_cut_ms = self.clock.ms() - self.cfg.stale_s * 1000
        for underlying in self.universe:
            mapped = by_underlying.get(underlying)
            if not mapped:
                status = "unresolved"
                item = {"symbol": underlying, "status": status, "mapped": False,
                        "subscribed": False, "warmed": False, "ticks_received": 0,
                        "evaluations": 0, "last_evaluated_candle": None}
            else:
                token, contract = mapped
                sub = self.feed.subs.get(token)
                evaluation = self.evaluation.get(token, {})
                last_eval = evaluation.get("evaluated_at")
                age = None
                if last_eval:
                    age = max(0.0, (now - datetime.fromisoformat(last_eval)).total_seconds())
                if not in_session:
                    status = "market_closed"
                elif not sub or not sub.sent:
                    status = "not_subscribed"
                elif token not in self.warmed:
                    status = "history_warming"
                elif not sub.received:
                    status = "waiting_for_tick"
                elif sub.last_recv < stale_cut_ms:
                    status = "stale_feed"
                elif not last_eval:
                    status = "waiting_for_closed_candle"
                elif age is not None and age > BUCKET.total_seconds() + self.cfg.grace_s + self.cfg.tick_s:
                    status = "evaluation_delayed"
                else:
                    status = "evaluated"
                item = {
                    "symbol": underlying, "status": status, "mapped": True,
                    "contract": contract.symbol, "token": token,
                    "subscribed": bool(sub and sub.sent),
                    "warmed": token in self.warmed,
                    "tick_received": bool(sub and sub.received),
                    "tick_age_seconds": (round(max(0, self.clock.ms() - sub.last_recv) / 1000, 1)
                                         if sub and sub.last_recv else None),
                    "ticks_received": sub.ticks if sub else 0,
                    "evaluations": evaluation.get("count", 0),
                    "last_evaluated_candle": evaluation.get("bar_start"),
                    "last_evaluated_at": last_eval,
                }
            counts[item["status"]] += 1
            symbols.append(item)
        return {
            "configured": len(self.universe),
            "mapped": len(self.names),
            "warmed": len(self.warmed),
            "evaluated": counts["evaluated"],
            "counts_by_status": dict(sorted(counts.items())),
            "symbols": symbols,
        }

    def health_text(self) -> str:
        e = self.errors()
        return "❗ Errors:\n- " + "\n- ".join(e) if e else "✅ No errors"

    # ---- lifecycle ---------------------------------------------------------
    async def supervise(self, name, fn):
        while True:
            try:
                await fn()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.error("worker %s crashed: %s", name, self.broker.redact(repr(e)))
                self.stats["worker_restarts"] += 1
                if name in ("feed", "consumer", "candles"):
                    self.feed._gap()
            await asyncio.sleep(2)

    async def watch(self):
        """Push a Telegram alert when a problem persists, and again when it clears."""
        bad_since = None
        told = False
        while True:
            await asyncio.sleep(30)
            if self.errors():
                bad_since = bad_since or self.clock.time()
                if not told and self.clock.time() - bad_since >= 180:
                    self.telegram.send(self.health_text(), ttl=1800)
                    told = True
            else:
                if told:
                    self.telegram.send("✅ Recovered", ttl=1800)
                bad_since, told = None, False

    async def run(self):
        missing = self.cfg.missing()
        if missing:
            self.config_errors.append("missing environment variables: " + ", ".join(missing))
        try:
            self.universe = load_universe(self.cfg.universe_file, self.cfg.universe_size)
        except ValueError as e:
            self.config_errors.append(str(e))
        if self.config_errors:
            log.error("not starting: %s", self.config_errors)
        try:
            await asyncio.to_thread(self.ledger.ping)
            rows = await asyncio.to_thread(self.ledger.active_trades, self.clock.now().date())
            for row in rows:
                self.strategy.trades[row["token"]] = Trade(
                    row["side"], row["entry"], row["stop"],
                    datetime.fromisoformat(row["opened_at"]), datetime.fromisoformat(row["bar_start"]))
            self.db_error = None
        except Exception as exc:
            self.db_error = f"{type(exc).__name__}: {exc}"
            self.config_errors.append("database unavailable at startup: " + self.db_error)
            log.exception("database startup check failed; refusing to start strategy")
        await self.broker.start()
        jobs = [("telegram", self.telegram.run)]
        if not self.config_errors:
            jobs += [("mapping", self.mapping_loop), ("feed", self.feed.run),
                     ("consumer", self.feed.consume), ("candles", self.candle_loop),
                     ("history", self.history_loop), ("watch", self.watch)]
        tasks = [asyncio.create_task(self.supervise(n, f)) for n, f in jobs]
        try:
            await asyncio.gather(*tasks)
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await self.broker.close()
            await asyncio.to_thread(self.ledger.close)
