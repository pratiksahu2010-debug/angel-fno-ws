"""Durable signal/trade/outbox ledger backed by Neon PostgreSQL or local SQLite.

All methods are synchronous by design; callers in async code MUST use asyncio.to_thread.
"""
from __future__ import annotations

import sqlite3
import threading
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse


class SignalLedger:
    def __init__(self, path: str, database_url: str = ""):
        self.pg = bool(database_url)
        self.pool = None
        self.db = None
        self.lock = threading.RLock()
        if self.pg:
            try:
                from psycopg_pool import ConnectionPool
            except ImportError as exc:
                raise RuntimeError("PostgreSQL requires psycopg[binary,pool]") from exc
            if urlparse(database_url).scheme not in ("postgres", "postgresql"):
                raise ValueError("DATABASE_URL must be a PostgreSQL connection URL")
            self.pool = ConnectionPool(conninfo=database_url, min_size=1, max_size=3,
                                       timeout=8, max_waiting=128, open=True,
                                       kwargs={"autocommit": True, "connect_timeout": 8, "row_factory": __import__("psycopg").rows.dict_row,
                                               "application_name": "angel-fno-ws"})
            self._init_postgres()
        else:
            target = Path(path)
            target.parent.mkdir(parents=True, exist_ok=True)
            self.db = sqlite3.connect(str(target), timeout=10, isolation_level=None, check_same_thread=False)
            self.db.row_factory = sqlite3.Row
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA busy_timeout=10000")
            self._init_sqlite()

    def _init_sqlite(self):
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS signals(signal_key TEXT PRIMARY KEY,symbol TEXT NOT NULL,token TEXT NOT NULL,
          side TEXT NOT NULL,candle_start TEXT NOT NULL,accepted_at TEXT NOT NULL,
          UNIQUE(symbol,side,candle_start));
        CREATE TABLE IF NOT EXISTS active_trades(token TEXT PRIMARY KEY,symbol TEXT NOT NULL UNIQUE,
          signal_key TEXT NOT NULL UNIQUE,side TEXT NOT NULL,entry REAL NOT NULL,stop REAL NOT NULL,
          opened_at TEXT NOT NULL,bar_start TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS deliveries(delivery_key TEXT PRIMARY KEY,body TEXT NOT NULL,
          created_at REAL NOT NULL,expires_at REAL NOT NULL,status TEXT NOT NULL DEFAULT 'queued');
        CREATE TABLE IF NOT EXISTS symbol_evaluations(id INTEGER PRIMARY KEY AUTOINCREMENT,
          symbol TEXT NOT NULL,token TEXT NOT NULL,candle_start TEXT NOT NULL,evaluated_at TEXT NOT NULL,
          outcome TEXT NOT NULL,reason TEXT NOT NULL,quality_score REAL,adx REAL,rvol REAL,
          UNIQUE(token,candle_start));
        CREATE TABLE IF NOT EXISTS health_events(id INTEGER PRIMARY KEY AUTOINCREMENT,
          occurred_at TEXT NOT NULL,component TEXT NOT NULL,event TEXT NOT NULL,detail TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS trade_history(signal_key TEXT PRIMARY KEY,symbol TEXT NOT NULL,token TEXT NOT NULL,
          side TEXT NOT NULL,entry DOUBLE PRECISION NOT NULL,stop_at_exit DOUBLE PRECISION NOT NULL,
          opened_at TEXT NOT NULL,closed_at TEXT NOT NULL,exit_price DOUBLE PRECISION NOT NULL,
          reason TEXT NOT NULL,points DOUBLE PRECISION NOT NULL,holding_minutes INTEGER NOT NULL);
        """)
        self.db.execute("UPDATE deliveries SET status='unknown' WHERE status='sending'")

    def _init_postgres(self):
        ddl = """
        CREATE TABLE IF NOT EXISTS signals(signal_key TEXT PRIMARY KEY,symbol TEXT NOT NULL,token TEXT NOT NULL,
          side TEXT NOT NULL,candle_start TEXT NOT NULL,accepted_at TEXT NOT NULL,
          UNIQUE(symbol,side,candle_start));
        CREATE TABLE IF NOT EXISTS active_trades(token TEXT PRIMARY KEY,symbol TEXT NOT NULL UNIQUE,
          signal_key TEXT NOT NULL UNIQUE,side TEXT NOT NULL,entry DOUBLE PRECISION NOT NULL,
          stop DOUBLE PRECISION NOT NULL,opened_at TEXT NOT NULL,bar_start TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS deliveries(delivery_key TEXT PRIMARY KEY,body TEXT NOT NULL,
          created_at DOUBLE PRECISION NOT NULL,expires_at DOUBLE PRECISION NOT NULL,
          status TEXT NOT NULL DEFAULT 'queued');
        CREATE INDEX IF NOT EXISTS deliveries_queue_idx ON deliveries(status,created_at);
        CREATE TABLE IF NOT EXISTS symbol_evaluations(id BIGSERIAL PRIMARY KEY,symbol TEXT NOT NULL,
          token TEXT NOT NULL,candle_start TEXT NOT NULL,evaluated_at TEXT NOT NULL,outcome TEXT NOT NULL,
          reason TEXT NOT NULL,quality_score DOUBLE PRECISION,adx DOUBLE PRECISION,rvol DOUBLE PRECISION,
          UNIQUE(token,candle_start));
        CREATE INDEX IF NOT EXISTS symbol_eval_time_idx ON symbol_evaluations(evaluated_at);
        CREATE TABLE IF NOT EXISTS health_events(id BIGSERIAL PRIMARY KEY,occurred_at TEXT NOT NULL,
          component TEXT NOT NULL,event TEXT NOT NULL,detail TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS health_events_time_idx ON health_events(occurred_at);
        CREATE TABLE IF NOT EXISTS trade_history(signal_key TEXT PRIMARY KEY,symbol TEXT NOT NULL,token TEXT NOT NULL,
          side TEXT NOT NULL,entry DOUBLE PRECISION NOT NULL,initial_stop DOUBLE PRECISION NOT NULL,
          opened_at TEXT NOT NULL,closed_at TEXT NOT NULL,exit_price DOUBLE PRECISION NOT NULL,
          reason TEXT NOT NULL,points DOUBLE PRECISION NOT NULL,holding_minutes INTEGER NOT NULL);
        CREATE INDEX IF NOT EXISTS trade_history_closed_idx ON trade_history(closed_at);
        """
        with self.pool.connection() as conn:
            with conn.transaction():
                conn.execute(ddl)
                conn.execute("UPDATE deliveries SET status='unknown' WHERE status='sending'")

    def _conn(self):
        return self.pool.connection() if self.pg else _SQLiteContext(self.db, self.lock)

    @staticmethod
    def identity(sig, symbol=None):
        return f"{symbol or sig.token}|{sig.side}|{sig.snap.start.isoformat()}"

    def reserve_entry(self, sig, now, body, ttl, symbol=None):
        symbol = symbol or sig.token
        key = self.identity(sig, symbol)
        delivery_key = f"entry:{key}"
        with self._conn() as conn:
            with conn.transaction():
                cur = conn.execute("SELECT 1 FROM active_trades WHERE symbol=%s" if self.pg else
                                   "SELECT 1 FROM active_trades WHERE symbol=?", (symbol,))
                if cur.fetchone():
                    return None
                sql = ("INSERT INTO signals VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING" if self.pg else
                       "INSERT OR IGNORE INTO signals VALUES (?,?,?,?,?,?)")
                cur = conn.execute(sql, (key,symbol,sig.token,sig.side,sig.snap.start.isoformat(),now.isoformat()))
                if cur.rowcount != 1:
                    return None
                sql = ("INSERT INTO active_trades VALUES (%s,%s,%s,%s,%s,%s,%s,%s)" if self.pg else
                       "INSERT INTO active_trades VALUES (?,?,?,?,?,?,?,?)")
                conn.execute(sql,(sig.token,symbol,key,sig.side,sig.price,sig.stop,now.isoformat(),sig.snap.start.isoformat()))
                created=time.time()
                sql = ("INSERT INTO deliveries(delivery_key,body,created_at,expires_at) VALUES (%s,%s,%s,%s)" if self.pg else
                       "INSERT INTO deliveries(delivery_key,body,created_at,expires_at) VALUES (?,?,?,?)")
                conn.execute(sql,(delivery_key,body[:4000],created,created+ttl))
        return delivery_key

    def update_stop(self, token, side, stop):
        if side not in ("CALL","PUT"):
            return False
        op = "<" if side == "CALL" else ">"
        sql = f"UPDATE active_trades SET stop=? WHERE token=? AND side=? AND stop{op}?" 
        if self.pg:
            sql = sql.replace("?", "%s")
        with self._conn() as conn:
            cur=conn.execute(sql,(stop,token,side,stop))
            return cur.rowcount == 1

    def close_trade(self, token, body, ttl, exit_price=None, reason="", closed_at=None, points=0.0, minutes=0):
        with self._conn() as conn:
            with conn.transaction():
                ph = "%s" if self.pg else "?"
                row=conn.execute(f"SELECT * FROM active_trades WHERE token={ph}",(token,)).fetchone()
                if row is None:
                    return None
                key = row["signal_key"]
                delivery_key=f"exit:{key}"
                if exit_price is not None:
                    history_sql = ("INSERT INTO trade_history VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING" if self.pg else
                                   "INSERT OR IGNORE INTO trade_history VALUES (?,?,?,?,?,?,?,?,?,?,?,?)")
                    conn.execute(history_sql,(key,row["symbol"],row["token"],row["side"],row["entry"],row["stop"],
                        row["opened_at"],closed_at or datetime.now().astimezone().isoformat(),exit_price,
                        reason,float(points),int(minutes)))
                conn.execute(f"DELETE FROM active_trades WHERE token={ph}",(token,))
                created=time.time()
                sql=("INSERT INTO deliveries(delivery_key,body,created_at,expires_at) VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING" if self.pg else
                     "INSERT OR IGNORE INTO deliveries(delivery_key,body,created_at,expires_at) VALUES (?,?,?,?)")
                conn.execute(sql,(delivery_key,body[:4000],created,created+ttl))
        return delivery_key

    def active_trades(self, today):
        ph="%s" if self.pg else "?"
        with self._conn() as conn:
            conn.execute(f"DELETE FROM active_trades WHERE substr(opened_at,1,10)<{ph}",(today.isoformat(),))
            return [dict(r) for r in conn.execute("SELECT * FROM active_trades").fetchall()]

    def retain(self, tokens):
        with self._conn() as conn:
            if not tokens:
                conn.execute("DELETE FROM active_trades")
                return
            marks=",".join(("%s" if self.pg else "?") for _ in tokens)
            conn.execute(f"DELETE FROM active_trades WHERE token NOT IN ({marks})",tuple(tokens))

    def queue_delivery(self,key,body,ttl):
        now=time.time()
        sql=("INSERT INTO deliveries(delivery_key,body,created_at,expires_at) VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING" if self.pg else
             "INSERT OR IGNORE INTO deliveries(delivery_key,body,created_at,expires_at) VALUES (?,?,?,?)")
        with self._conn() as conn:
            return conn.execute(sql,(key,body[:4000],now,now+ttl)).rowcount == 1

    def next_delivery(self):
        now=time.time()
        with self._conn() as conn:
            ph="%s" if self.pg else "?"
            conn.execute(f"UPDATE deliveries SET status='expired' WHERE status='queued' AND expires_at<={ph}",(now,))
            row=conn.execute("SELECT delivery_key,body,expires_at FROM deliveries WHERE status='queued' ORDER BY created_at LIMIT 1").fetchone()
            return dict(row) if row else None

    def mark_sending(self,key):
        ph="%s" if self.pg else "?"
        with self._conn() as conn:
            return conn.execute(f"UPDATE deliveries SET status='sending' WHERE delivery_key={ph} AND status='queued'",(key,)).rowcount == 1

    def finish_delivery(self,key,status):
        ph="%s" if self.pg else "?"
        with self._conn() as conn:
            conn.execute(f"UPDATE deliveries SET status={ph} WHERE delivery_key={ph}",(status,key))

    def record_evaluation(self, symbol, token, candle_start, evaluated_at, outcome, reason="",
                          quality_score=None, adx=None, rvol=None):
        values=(symbol,token,candle_start,evaluated_at,outcome,reason[:500],quality_score,adx,rvol)
        sql=("INSERT INTO symbol_evaluations(symbol,token,candle_start,evaluated_at,outcome,reason,quality_score,adx,rvol) "
             "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(token,candle_start) DO UPDATE SET "
             "evaluated_at=EXCLUDED.evaluated_at,outcome=EXCLUDED.outcome,reason=EXCLUDED.reason,"
             "quality_score=EXCLUDED.quality_score,adx=EXCLUDED.adx,rvol=EXCLUDED.rvol" if self.pg else
             "INSERT INTO symbol_evaluations(symbol,token,candle_start,evaluated_at,outcome,reason,quality_score,adx,rvol) "
             "VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT(token,candle_start) DO UPDATE SET evaluated_at=excluded.evaluated_at,"
             "outcome=excluded.outcome,reason=excluded.reason,quality_score=excluded.quality_score,adx=excluded.adx,rvol=excluded.rvol")
        with self._conn() as conn:
            conn.execute(sql,values)

    def record_health_event(self, component, event, detail, occurred_at=None):
        sql=("INSERT INTO health_events(occurred_at,component,event,detail) VALUES (%s,%s,%s,%s)" if self.pg else
             "INSERT INTO health_events(occurred_at,component,event,detail) VALUES (?,?,?,?)")
        with self._conn() as conn:
            conn.execute(sql,(occurred_at or datetime.now().astimezone().isoformat(),component,event,detail[:1000]))

    def analytics_summary(self):
        with self._conn() as conn:
            signals = conn.execute("SELECT COUNT(*) AS total FROM signals").fetchone()
            trades = conn.execute("""SELECT COUNT(*) AS total,
                SUM(CASE WHEN points>0 THEN 1 ELSE 0 END) AS wins,
                SUM(CASE WHEN points<0 THEN 1 ELSE 0 END) AS losses,
                AVG(points) AS average_points, SUM(points) AS net_points
                FROM trade_history""").fetchone()
            evaluations = conn.execute("""SELECT COUNT(*) AS total,
                SUM(CASE WHEN outcome='signal' THEN 1 ELSE 0 END) AS signals
                FROM symbol_evaluations""").fetchone()
            reasons = conn.execute("""SELECT reason,COUNT(*) AS count FROM symbol_evaluations
                GROUP BY reason ORDER BY count DESC LIMIT 12""").fetchall()
        total = int(trades["total"] or 0)
        wins = int(trades["wins"] or 0)
        return {
            "accepted_signals": int(signals["total"] or 0),
            "closed_trades": total, "wins": wins,
            "losses": int(trades["losses"] or 0),
            "win_rate_percent": round(100 * wins / total, 2) if total else None,
            "average_futures_points": round(float(trades["average_points"]), 2)
                if trades["average_points"] is not None else None,
            "net_futures_points": round(float(trades["net_points"]), 2)
                if trades["net_points"] is not None else 0.0,
            "evaluations": int(evaluations["total"] or 0),
            "evaluation_signals": int(evaluations["signals"] or 0),
            "top_evaluation_reasons": [dict(r) for r in reasons],
        }

    def ping(self):
        with self._conn() as conn:
            conn.execute("SELECT 1").fetchone()
        return True

    def close(self):
        if self.pool:
            self.pool.close()
        if self.db:
            self.db.close()


class _SQLiteContext:
    def __init__(self, db, lock):
        self.db=db
        self.lock=lock
    def __enter__(self):
        self.lock.acquire()
        return self
    def __exit__(self, typ, value, tb):
        self.lock.release()
        return False
    def __getattr__(self, name):
        return getattr(self.db, name)
    class _Transaction:
        def __init__(self, db):
            self.db=db
        def __enter__(self):
            self.db.execute("BEGIN IMMEDIATE")
        def __exit__(self, typ, value, tb):
            self.db.execute("ROLLBACK" if typ else "COMMIT")
            return False
    def transaction(self):
        return self._Transaction(self.db)
