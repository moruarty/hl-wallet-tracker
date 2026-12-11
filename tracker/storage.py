"""SQLite storage for which chat tracks which wallet."""
import json
import os
import sqlite3
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation


@dataclass(frozen=True)
class TrackedWallet:
    chat_id: int
    address: str
    label: str


def binance_history_id(h: dict) -> str:
    pid = h.get("positionId")
    if pid is not None:
        return str(pid)
    return f"{h['symbol']}:{str(h.get('side', '')).upper()}:{h.get('opened') or 0}"


def binance_history_update_time(h: dict) -> int:
    return int(h.get("updateTime") or h.get("closed") or h.get("opened") or 0)


class Storage:
    def __init__(self, path: str):
        if os.path.dirname(path):
            os.makedirs(os.path.dirname(path), exist_ok=True)
        self._db = sqlite3.connect(path)
        self._db.execute(
            """CREATE TABLE IF NOT EXISTS tracked (
                chat_id INTEGER NOT NULL,
                address TEXT NOT NULL,
                label TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (chat_id, address)
            )"""
        )
        self._db.execute(
            """CREATE TABLE IF NOT EXISTS binance_tracked (
                chat_id INTEGER NOT NULL,
                portfolio_id TEXT NOT NULL,
                label TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (chat_id, portfolio_id)
            )"""
        )
        # The newest trade time seen per trader, so trades made while the bot was down are still reported.
        self._db.execute(
            "CREATE TABLE IF NOT EXISTS binance_cursor (portfolio_id TEXT PRIMARY KEY, last_ms INTEGER NOT NULL)"
        )
        self._db.execute(
            """CREATE TABLE IF NOT EXISTS muted_tickers (
                chat_id INTEGER NOT NULL,
                target TEXT NOT NULL,
                ticker TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (chat_id, target, ticker)
            )"""
        )
        self._db.execute(
            """CREATE TABLE IF NOT EXISTS chat_settings (
                chat_id INTEGER PRIMARY KEY,
                min_notional TEXT NOT NULL DEFAULT '0'
            )"""
        )
        # Persistent incremental snapshot for rebuilding hidden Binance positions without re-fetching every page.
        self._db.execute(
            """CREATE TABLE IF NOT EXISTS binance_sync_state (
                portfolio_id TEXT PRIMARY KEY,
                synced_ms INTEGER NOT NULL,
                oldest_ms INTEGER NOT NULL,
                cut_off INTEGER NOT NULL DEFAULT 0
            )"""
        )
        self._db.execute(
            """CREATE TABLE IF NOT EXISTS binance_trades (
                portfolio_id TEXT NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                position_side TEXT NOT NULL,
                order_time INTEGER NOT NULL,
                order_update_time INTEGER NOT NULL,
                executed_qty TEXT NOT NULL,
                avg_price TEXT NOT NULL,
                total_pnl TEXT NOT NULL,
                PRIMARY KEY (portfolio_id, symbol, side, position_side, order_time)
            )"""
        )
        self._db.execute(
            "CREATE INDEX IF NOT EXISTS idx_binance_trades_updated ON binance_trades(portfolio_id, order_update_time)"
        )
        self._db.execute(
            """CREATE TABLE IF NOT EXISTS binance_position_history (
                portfolio_id TEXT NOT NULL,
                position_id TEXT NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                status TEXT NOT NULL,
                opened INTEGER,
                closed INTEGER,
                avg_cost TEXT,
                update_time INTEGER NOT NULL,
                PRIMARY KEY (portfolio_id, position_id)
            )"""
        )
        # Active Hyperliquid chase sessions; auto-pruned once idle so the table stays near-empty.
        self._db.execute(
            """CREATE TABLE IF NOT EXISTS hl_chase_state (
                chat_id INTEGER NOT NULL,
                address TEXT NOT NULL,
                coin TEXT NOT NULL,
                state_json TEXT NOT NULL,
                updated_at REAL NOT NULL,
                active INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (chat_id, address, coin)
            )"""
        )
        cols = {r[1] for r in self._db.execute("PRAGMA table_info(hl_chase_state)").fetchall()}
        if "active" not in cols:
            self._db.execute("ALTER TABLE hl_chase_state ADD COLUMN active INTEGER NOT NULL DEFAULT 0")
        self._db.commit()

    # ---- Binance lead traders ------------------------------------------------
    def track_binance(self, chat_id: int, portfolio_id: str, label: str) -> bool:
        """Insert or relabel. Returns True if the trader was newly added to this chat."""
        exists = self._db.execute(
            "SELECT 1 FROM binance_tracked WHERE chat_id=? AND portfolio_id=?", (chat_id, portfolio_id)
        ).fetchone()
        self._db.execute(
            "INSERT INTO binance_tracked(chat_id, portfolio_id, label) VALUES(?,?,?) "
            "ON CONFLICT(chat_id, portfolio_id) DO UPDATE SET label=excluded.label",
            (chat_id, portfolio_id, label),
        )
        self._db.commit()
        return exists is None

    def untrack_binance(self, chat_id: int, id_or_label: str) -> list[TrackedWallet]:
        key = id_or_label.strip()
        rows = self._db.execute(
            "SELECT chat_id, portfolio_id, label FROM binance_tracked "
            "WHERE chat_id=? AND (portfolio_id=? OR lower(label)=lower(?))",
            (chat_id, key, key),
        ).fetchall()
        for row in rows:
            self._db.execute("DELETE FROM binance_tracked WHERE chat_id=? AND portfolio_id=?", (chat_id, row[1]))
            self._db.execute("DELETE FROM muted_tickers WHERE chat_id=? AND target=?", (chat_id, row[1]))
        self._db.commit()
        return [TrackedWallet(*r) for r in rows]

    def binance_for_chat(self, chat_id: int) -> list[TrackedWallet]:
        rows = self._db.execute(
            "SELECT chat_id, portfolio_id, label FROM binance_tracked WHERE chat_id=? ORDER BY created_at",
            (chat_id,),
        ).fetchall()
        return [TrackedWallet(*r) for r in rows]

    def all_binance(self) -> list[TrackedWallet]:
        """Every tracked trader; `address` holds the portfolio ID."""
        rows = self._db.execute("SELECT chat_id, portfolio_id, label FROM binance_tracked").fetchall()
        return [TrackedWallet(*r) for r in rows]

    def binance_label_taken(self, chat_id: int, label: str, except_id: str) -> bool:
        return self._db.execute(
            "SELECT 1 FROM binance_tracked WHERE chat_id=? AND lower(label)=lower(?) AND portfolio_id<>?",
            (chat_id, label, except_id),
        ).fetchone() is not None

    def binance_cursor(self, portfolio_id: str) -> int | None:
        row = self._db.execute(
            "SELECT last_ms FROM binance_cursor WHERE portfolio_id=?", (portfolio_id,)
        ).fetchone()
        return row[0] if row else None

    def set_binance_cursor(self, portfolio_id: str, last_ms: int) -> None:
        self._db.execute(
            "INSERT INTO binance_cursor(portfolio_id, last_ms) VALUES(?,?) "
            "ON CONFLICT(portfolio_id) DO UPDATE SET last_ms=max(last_ms, excluded.last_ms)",
            (portfolio_id, last_ms),
        )
        self._db.commit()

    def clear_binance_cursor(self, portfolio_id: str) -> None:
        """Once nobody tracks a trader, so tracking them again later doesn't replay old trades."""
        self._db.execute("DELETE FROM binance_cursor WHERE portfolio_id=?", (portfolio_id,))
        self._db.commit()

    # ---- Binance position rebuild snapshots ----------------------------------
    def binance_sync_state(self, portfolio_id: str) -> dict | None:
        row = self._db.execute(
            "SELECT synced_ms, oldest_ms, cut_off FROM binance_sync_state WHERE portfolio_id=?",
            (portfolio_id,),
        ).fetchone()
        if not row:
            return None
        return {"synced_ms": row[0], "oldest_ms": row[1], "cut_off": bool(row[2])}

    def set_binance_sync_state(self, portfolio_id: str, synced_ms: int, oldest_ms: int, cut_off: bool) -> None:
        self._db.execute(
            "INSERT INTO binance_sync_state(portfolio_id, synced_ms, oldest_ms, cut_off) VALUES(?,?,?,?) "
            "ON CONFLICT(portfolio_id) DO UPDATE SET synced_ms=excluded.synced_ms, "
            "oldest_ms=excluded.oldest_ms, cut_off=excluded.cut_off",
            (portfolio_id, synced_ms, oldest_ms, int(cut_off)),
        )
        self._db.commit()

    def update_binance_synced_ms(self, portfolio_id: str, synced_ms: int) -> None:
        self._db.execute(
            "UPDATE binance_sync_state SET synced_ms=max(synced_ms, ?) WHERE portfolio_id=?",
            (synced_ms, portfolio_id),
        )
        self._db.commit()

    @staticmethod
    def _trade_row(portfolio_id: str, t: dict) -> tuple:
        return (
            portfolio_id, t["symbol"], t["side"], t["positionSide"], int(t["orderTime"]),
            int(t["orderUpdateTime"]), str(t["executedQty"]), str(t["avgPrice"]), str(t.get("totalPnl", "0")),
        )

    def upsert_binance_trades(self, portfolio_id: str, trades: list[dict]) -> None:
        if not trades:
            return
        self._db.executemany(
            """INSERT INTO binance_trades(
                portfolio_id, symbol, side, position_side, order_time,
                order_update_time, executed_qty, avg_price, total_pnl
            ) VALUES(?,?,?,?,?,?,?,?,?)
            ON CONFLICT(portfolio_id, symbol, side, position_side, order_time) DO UPDATE SET
                order_update_time=excluded.order_update_time,
                executed_qty=excluded.executed_qty,
                avg_price=excluded.avg_price,
                total_pnl=excluded.total_pnl""",
            [self._trade_row(portfolio_id, t) for t in trades],
        )
        self._db.commit()

    def replace_binance_trades(self, portfolio_id: str, trades: list[dict]) -> None:
        self._db.execute("DELETE FROM binance_trades WHERE portfolio_id=?", (portfolio_id,))
        if trades:
            self._db.executemany(
                """INSERT INTO binance_trades(
                    portfolio_id, symbol, side, position_side, order_time,
                    order_update_time, executed_qty, avg_price, total_pnl
                ) VALUES(?,?,?,?,?,?,?,?,?)
                ON CONFLICT(portfolio_id, symbol, side, position_side, order_time) DO UPDATE SET
                    order_update_time=excluded.order_update_time,
                    executed_qty=excluded.executed_qty,
                    avg_price=excluded.avg_price,
                    total_pnl=excluded.total_pnl""",
                [self._trade_row(portfolio_id, t) for t in trades],
            )
        self._db.commit()

    def binance_trades(self, portfolio_id: str) -> list[dict]:
        rows = self._db.execute(
            """SELECT symbol, side, position_side, order_time, order_update_time, executed_qty, avg_price, total_pnl
            FROM binance_trades WHERE portfolio_id=? ORDER BY order_update_time""",
            (portfolio_id,),
        ).fetchall()
        return [
            {
                "symbol": r[0], "side": r[1], "positionSide": r[2], "orderTime": r[3],
                "orderUpdateTime": r[4], "executedQty": r[5], "avgPrice": r[6], "totalPnl": r[7],
            }
            for r in rows
        ]

    def binance_position_history_versions(self, portfolio_id: str) -> dict[str, tuple[str, int]]:
        rows = self._db.execute(
            "SELECT position_id, status, update_time FROM binance_position_history WHERE portfolio_id=?",
            (portfolio_id,),
        ).fetchall()
        return {r[0]: (r[1], r[2]) for r in rows}

    def upsert_binance_position_history(self, portfolio_id: str, history: list[dict]) -> None:
        if not history:
            return
        rows = [
            (
                portfolio_id, binance_history_id(h), h["symbol"], h["side"], h["status"],
                h.get("opened"), h.get("closed"),
                str(h["avgCost"]) if h.get("avgCost") is not None else None,
                binance_history_update_time(h),
            )
            for h in history
        ]
        self._db.executemany(
            """INSERT INTO binance_position_history(
                portfolio_id, position_id, symbol, side, status, opened, closed, avg_cost, update_time
            ) VALUES(?,?,?,?,?,?,?,?,?)
            ON CONFLICT(portfolio_id, position_id) DO UPDATE SET
                status=excluded.status,
                opened=excluded.opened,
                closed=excluded.closed,
                avg_cost=excluded.avg_cost,
                update_time=excluded.update_time""",
            rows,
        )
        self._db.commit()

    def binance_position_history(self, portfolio_id: str) -> list[dict]:
        rows = self._db.execute(
            """SELECT position_id, symbol, side, status, opened, closed, avg_cost, update_time
            FROM binance_position_history WHERE portfolio_id=? ORDER BY update_time DESC""",
            (portfolio_id,),
        ).fetchall()
        return [
            {
                "positionId": r[0], "symbol": r[1], "side": r[2], "status": r[3],
                "opened": r[4], "closed": r[5], "avgCost": r[6], "updateTime": r[7],
            }
            for r in rows
        ]

    def prune_binance_snapshot(self, portfolio_id: str, cutoff_ms: int) -> None:
        self._db.execute(
            "DELETE FROM binance_trades WHERE portfolio_id=? AND order_update_time < ?",
            (portfolio_id, cutoff_ms),
        )
        self._db.execute(
            "DELETE FROM binance_position_history WHERE portfolio_id=? AND status='All Closed' "
            "AND closed IS NOT NULL AND closed < ?",
            (portfolio_id, cutoff_ms),
        )
        self._db.commit()

    def clear_binance_snapshot(self, portfolio_id: str) -> None:
        self._db.execute("DELETE FROM binance_sync_state WHERE portfolio_id=?", (portfolio_id,))
        self._db.execute("DELETE FROM binance_trades WHERE portfolio_id=?", (portfolio_id,))
        self._db.execute("DELETE FROM binance_position_history WHERE portfolio_id=?", (portfolio_id,))
        self._db.commit()

    # ---- Hyperliquid wallets ---------------------------------------------------
    def track(self, chat_id: int, address: str, label: str) -> bool:
        """Insert or relabel. Returns True if the wallet was newly added to this chat."""
        exists = self._db.execute(
            "SELECT 1 FROM tracked WHERE chat_id=? AND address=?", (chat_id, address)
        ).fetchone()
        self._db.execute(
            "INSERT INTO tracked(chat_id, address, label) VALUES(?,?,?) "
            "ON CONFLICT(chat_id, address) DO UPDATE SET label=excluded.label",
            (chat_id, address, label),
        )
        self._db.commit()
        return exists is None

    def untrack(self, chat_id: int, wallet_or_label: str) -> list[TrackedWallet]:
        key = wallet_or_label.strip()
        rows = self._db.execute(
            "SELECT chat_id, address, label FROM tracked "
            "WHERE chat_id=? AND (address=? OR lower(label)=lower(?))",
            (chat_id, key.lower(), key),
        ).fetchall()
        removed = [TrackedWallet(*r) for r in rows]
        for w in removed:
            self._db.execute("DELETE FROM tracked WHERE chat_id=? AND address=?", (chat_id, w.address))
            self._db.execute("DELETE FROM muted_tickers WHERE chat_id=? AND target=?", (chat_id, w.address))
            self._db.execute("DELETE FROM hl_chase_state WHERE chat_id=? AND address=?", (chat_id, w.address))
        self._db.commit()
        return removed

    def list_for_chat(self, chat_id: int) -> list[TrackedWallet]:
        rows = self._db.execute(
            "SELECT chat_id, address, label FROM tracked WHERE chat_id=? ORDER BY created_at", (chat_id,)
        ).fetchall()
        return [TrackedWallet(*r) for r in rows]

    def all(self) -> list[TrackedWallet]:
        rows = self._db.execute("SELECT chat_id, address, label FROM tracked").fetchall()
        return [TrackedWallet(*r) for r in rows]

    def label_taken(self, chat_id: int, label: str, except_address: str) -> bool:
        return self._db.execute(
            "SELECT 1 FROM tracked WHERE chat_id=? AND lower(label)=lower(?) AND address<>?",
            (chat_id, label, except_address),
        ).fetchone() is not None

    # ---- Muted tickers & alert filters ---------------------------------------
    def mute_ticker(self, chat_id: int, target: str, ticker: str) -> bool:
        """Mute a ticker for a wallet or Binance trader in this chat. Returns True if newly added."""
        key = ticker.strip().upper()
        cur = self._db.execute(
            "INSERT OR IGNORE INTO muted_tickers(chat_id, target, ticker) VALUES(?,?,?)",
            (chat_id, target, key),
        )
        self._db.commit()
        return cur.rowcount > 0

    def unmute_ticker(self, chat_id: int, target: str, ticker: str) -> bool:
        """Unmute a ticker for a wallet or Binance trader in this chat. Returns True if removed."""
        key = ticker.strip().upper()
        cur = self._db.execute(
            "DELETE FROM muted_tickers WHERE chat_id=? AND target=? AND ticker=?",
            (chat_id, target, key),
        )
        self._db.commit()
        return cur.rowcount > 0

    def muted_tickers(self, chat_id: int, target: str) -> set[str]:
        rows = self._db.execute(
            "SELECT ticker FROM muted_tickers WHERE chat_id=? AND target=?",
            (chat_id, target),
        ).fetchall()
        return {r[0] for r in rows}

    def all_muted_for_chat(self, chat_id: int) -> dict[str, list[str]]:
        rows = self._db.execute(
            "SELECT target, ticker FROM muted_tickers WHERE chat_id=? ORDER BY ticker",
            (chat_id,),
        ).fetchall()
        out: dict[str, list[str]] = {}
        for target, ticker in rows:
            out.setdefault(target, []).append(ticker)
        return out

    def min_notional(self, chat_id: int) -> Decimal:
        row = self._db.execute(
            "SELECT min_notional FROM chat_settings WHERE chat_id=?",
            (chat_id,),
        ).fetchone()
        if not row:
            return Decimal(0)
        try:
            val = Decimal(row[0])
            return val if val > 0 else Decimal(0)
        except InvalidOperation:
            return Decimal(0)

    def set_min_notional(self, chat_id: int, amount: Decimal) -> None:
        val = str(amount) if amount > 0 else "0"
        self._db.execute(
            "INSERT INTO chat_settings(chat_id, min_notional) VALUES(?,?) "
            "ON CONFLICT(chat_id) DO UPDATE SET min_notional=excluded.min_notional",
            (chat_id, val),
        )
        self._db.commit()

    # ---- Active Hyperliquid chase sessions (ephemeral, auto-pruned) ----------
    def get_chase_state(
        self, chat_id: int, address: str, coin: str, idle_cutoff: float, active_cutoff: float | None = None
    ) -> dict | None:
        row = self._db.execute(
            "SELECT state_json, updated_at, active FROM hl_chase_state WHERE chat_id=? AND address=? AND coin=?",
            (chat_id, address, coin),
        ).fetchone()
        if not row:
            return None
        min_ts = active_cutoff if (row[2] and active_cutoff is not None) else idle_cutoff
        if row[1] < min_ts:
            return None
        try:
            return json.loads(row[0])
        except ValueError:
            return None

    def save_chase_state(
        self, chat_id: int, address: str, coin: str, state: dict, updated_at: float, active: bool = False
    ) -> None:
        self._db.execute(
            "INSERT INTO hl_chase_state(chat_id, address, coin, state_json, updated_at, active) VALUES(?,?,?,?,?,?) "
            "ON CONFLICT(chat_id, address, coin) DO UPDATE SET "
            "state_json=excluded.state_json, updated_at=excluded.updated_at, active=excluded.active",
            (chat_id, address, coin, json.dumps(state), updated_at, int(active)),
        )
        self._db.commit()

    def delete_chase_state(self, chat_id: int, address: str, coin: str) -> None:
        self._db.execute(
            "DELETE FROM hl_chase_state WHERE chat_id=? AND address=? AND coin=?",
            (chat_id, address, coin),
        )
        self._db.commit()

    def prune_chase_states(self, idle_cutoff: float, active_cutoff: float | None = None) -> int:
        if active_cutoff is None:
            cur = self._db.execute("DELETE FROM hl_chase_state WHERE updated_at < ?", (idle_cutoff,))
        else:
            cur = self._db.execute(
                "DELETE FROM hl_chase_state WHERE (active = 0 AND updated_at < ?) OR (active = 1 AND updated_at < ?)",
                (idle_cutoff, active_cutoff),
            )
        self._db.commit()
        return cur.rowcount
