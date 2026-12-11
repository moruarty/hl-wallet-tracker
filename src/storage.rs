//! SQLite storage for tracked wallets, Binance traders, mutes, filters, snapshots, and chase state.
//! Keeps 100% schema parity with the existing `data/tracker.db`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::str::FromStr;
use std::sync::Mutex;

use rusqlite::{params, Connection, OptionalExtension};
use rust_decimal::Decimal;
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackedWallet {
    pub chat_id: i64,
    pub address: String,
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinanceSyncState {
    pub synced_ms: i64,
    pub oldest_ms: i64,
    pub cut_off: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredBinanceTrade {
    pub symbol: String,
    pub side: String,
    pub position_side: String,
    pub order_time: i64,
    pub order_update_time: i64,
    pub executed_qty: String,
    pub avg_price: String,
    pub total_pnl: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredPositionHistory {
    pub position_id: String,
    pub symbol: String,
    pub side: String,
    pub status: String,
    pub opened: Option<i64>,
    pub closed: Option<i64>,
    pub avg_cost: Option<String>,
    pub update_time: i64,
}

pub fn binance_history_id(h: &Value) -> String {
    if let Some(pid) = h.get("positionId").and_then(|v| {
        v.as_str()
            .map(ToString::to_string)
            .or_else(|| v.as_i64().map(|n| n.to_string()))
    }) {
        return pid;
    }
    let sym = h.get("symbol").and_then(Value::as_str).unwrap_or("");
    let side = h
        .get("side")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_uppercase();
    let opened = h.get("opened").and_then(Value::as_i64).unwrap_or(0);
    format!("{sym}:{side}:{opened}")
}

pub fn binance_history_update_time(h: &Value) -> i64 {
    h.get("updateTime")
        .and_then(Value::as_i64)
        .or_else(|| h.get("closed").and_then(Value::as_i64))
        .or_else(|| h.get("opened").and_then(Value::as_i64))
        .unwrap_or(0)
}

pub struct Storage {
    db: Mutex<Connection>,
}

impl Storage {
    pub fn open(path: impl AsRef<Path>) -> rusqlite::Result<Self> {
        let p = path.as_ref();
        if let Some(parent) = p.parent() {
            if !parent.as_os_str().is_empty() {
                let _ = fs::create_dir_all(parent);
            }
        }
        let conn = Connection::open(p)?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS tracked (
                chat_id INTEGER NOT NULL,
                address TEXT NOT NULL,
                label TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (chat_id, address)
            );
            CREATE TABLE IF NOT EXISTS binance_tracked (
                chat_id INTEGER NOT NULL,
                portfolio_id TEXT NOT NULL,
                label TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (chat_id, portfolio_id)
            );
            CREATE TABLE IF NOT EXISTS binance_cursor (
                portfolio_id TEXT PRIMARY KEY,
                last_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS muted_tickers (
                chat_id INTEGER NOT NULL,
                target TEXT NOT NULL,
                ticker TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (chat_id, target, ticker)
            );
            CREATE TABLE IF NOT EXISTS chat_settings (
                chat_id INTEGER PRIMARY KEY,
                min_notional TEXT NOT NULL DEFAULT '0'
            );
            CREATE TABLE IF NOT EXISTS binance_sync_state (
                portfolio_id TEXT PRIMARY KEY,
                synced_ms INTEGER NOT NULL,
                oldest_ms INTEGER NOT NULL,
                cut_off INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS binance_trades (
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
            );
            CREATE INDEX IF NOT EXISTS idx_binance_trades_updated
                ON binance_trades(portfolio_id, order_update_time);
            CREATE TABLE IF NOT EXISTS binance_position_history (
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
            );
            CREATE TABLE IF NOT EXISTS hl_chase_state (
                chat_id INTEGER NOT NULL,
                address TEXT NOT NULL,
                coin TEXT NOT NULL,
                state_json TEXT NOT NULL,
                updated_at REAL NOT NULL,
                active INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (chat_id, address, coin)
            );",
        )?;

        let mut stmt = conn.prepare("PRAGMA table_info(hl_chase_state)")?;
        let cols: HashSet<String> = stmt
            .query_map([], |row| row.get::<_, String>(1))?
            .filter_map(Result::ok)
            .collect();
        drop(stmt);
        if !cols.contains("active") {
            conn.execute(
                "ALTER TABLE hl_chase_state ADD COLUMN active INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }

        Ok(Self {
            db: Mutex::new(conn),
        })
    }

    // ---- Binance lead traders ------------------------------------------------

    pub fn track_binance(&self, chat_id: i64, portfolio_id: &str, label: &str) -> bool {
        let conn = self.db.lock().unwrap();
        let exists: Option<i64> = conn
            .query_row(
                "SELECT 1 FROM binance_tracked WHERE chat_id=?1 AND portfolio_id=?2",
                params![chat_id, portfolio_id],
                |r| r.get(0),
            )
            .optional()
            .unwrap_or(None);
        conn.execute(
            "INSERT INTO binance_tracked(chat_id, portfolio_id, label) VALUES(?1,?2,?3) \
             ON CONFLICT(chat_id, portfolio_id) DO UPDATE SET label=excluded.label",
            params![chat_id, portfolio_id, label],
        )
        .expect("track_binance failed");
        exists.is_none()
    }

    pub fn untrack_binance(&self, chat_id: i64, id_or_label: &str) -> Vec<TrackedWallet> {
        let key = id_or_label.trim();
        let conn = self.db.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT chat_id, portfolio_id, label FROM binance_tracked \
                 WHERE chat_id=?1 AND (portfolio_id=?2 OR lower(label)=lower(?3))",
            )
            .unwrap();
        let removed: Vec<TrackedWallet> = stmt
            .query_map(params![chat_id, key, key], |r| {
                Ok(TrackedWallet {
                    chat_id: r.get(0)?,
                    address: r.get(1)?,
                    label: r.get(2)?,
                })
            })
            .unwrap()
            .filter_map(Result::ok)
            .collect();
        drop(stmt);
        for w in &removed {
            let _ = conn.execute(
                "DELETE FROM binance_tracked WHERE chat_id=?1 AND portfolio_id=?2",
                params![chat_id, w.address],
            );
            let _ = conn.execute(
                "DELETE FROM muted_tickers WHERE chat_id=?1 AND target=?2",
                params![chat_id, w.address],
            );
        }
        removed
    }

    pub fn binance_for_chat(&self, chat_id: i64) -> Vec<TrackedWallet> {
        let conn = self.db.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT chat_id, portfolio_id, label FROM binance_tracked \
                 WHERE chat_id=?1 ORDER BY created_at",
            )
            .unwrap();
        stmt.query_map(params![chat_id], |r| {
            Ok(TrackedWallet {
                chat_id: r.get(0)?,
                address: r.get(1)?,
                label: r.get(2)?,
            })
        })
        .unwrap()
        .filter_map(Result::ok)
        .collect()
    }

    pub fn all_binance(&self) -> Vec<TrackedWallet> {
        let conn = self.db.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT chat_id, portfolio_id, label FROM binance_tracked")
            .unwrap();
        stmt.query_map([], |r| {
            Ok(TrackedWallet {
                chat_id: r.get(0)?,
                address: r.get(1)?,
                label: r.get(2)?,
            })
        })
        .unwrap()
        .filter_map(Result::ok)
        .collect()
    }

    pub fn binance_label_taken(&self, chat_id: i64, label: &str, except_id: &str) -> bool {
        let conn = self.db.lock().unwrap();
        conn.query_row(
            "SELECT 1 FROM binance_tracked WHERE chat_id=?1 AND lower(label)=lower(?2) AND portfolio_id<>?3",
            params![chat_id, label, except_id],
            |r| r.get::<_, i64>(0),
        )
        .optional()
        .unwrap_or(None)
        .is_some()
    }

    pub fn binance_cursor(&self, portfolio_id: &str) -> Option<i64> {
        let conn = self.db.lock().unwrap();
        conn.query_row(
            "SELECT last_ms FROM binance_cursor WHERE portfolio_id=?1",
            params![portfolio_id],
            |r| r.get(0),
        )
        .optional()
        .unwrap_or(None)
    }

    pub fn set_binance_cursor(&self, portfolio_id: &str, last_ms: i64) {
        let conn = self.db.lock().unwrap();
        let _ = conn.execute(
            "INSERT INTO binance_cursor(portfolio_id, last_ms) VALUES(?1,?2) \
             ON CONFLICT(portfolio_id) DO UPDATE SET last_ms=max(last_ms, excluded.last_ms)",
            params![portfolio_id, last_ms],
        );
    }

    pub fn clear_binance_cursor(&self, portfolio_id: &str) {
        let conn = self.db.lock().unwrap();
        let _ = conn.execute(
            "DELETE FROM binance_cursor WHERE portfolio_id=?1",
            params![portfolio_id],
        );
    }

    // ---- Binance position rebuild snapshots ----------------------------------

    pub fn binance_sync_state(&self, portfolio_id: &str) -> Option<BinanceSyncState> {
        let conn = self.db.lock().unwrap();
        conn.query_row(
            "SELECT synced_ms, oldest_ms, cut_off FROM binance_sync_state WHERE portfolio_id=?1",
            params![portfolio_id],
            |r| {
                Ok(BinanceSyncState {
                    synced_ms: r.get(0)?,
                    oldest_ms: r.get(1)?,
                    cut_off: r.get::<_, i64>(2)? != 0,
                })
            },
        )
        .optional()
        .unwrap_or(None)
    }

    pub fn set_binance_sync_state(
        &self,
        portfolio_id: &str,
        synced_ms: i64,
        oldest_ms: i64,
        cut_off: bool,
    ) {
        let conn = self.db.lock().unwrap();
        let _ = conn.execute(
            "INSERT INTO binance_sync_state(portfolio_id, synced_ms, oldest_ms, cut_off) VALUES(?1,?2,?3,?4) \
             ON CONFLICT(portfolio_id) DO UPDATE SET synced_ms=excluded.synced_ms, \
             oldest_ms=excluded.oldest_ms, cut_off=excluded.cut_off",
            params![portfolio_id, synced_ms, oldest_ms, i64::from(cut_off)],
        );
    }

    pub fn update_binance_synced_ms(&self, portfolio_id: &str, synced_ms: i64) {
        let conn = self.db.lock().unwrap();
        let _ = conn.execute(
            "UPDATE binance_sync_state SET synced_ms=max(synced_ms, ?1) WHERE portfolio_id=?2",
            params![synced_ms, portfolio_id],
        );
    }

    pub fn upsert_binance_trades(&self, portfolio_id: &str, trades: &[StoredBinanceTrade]) {
        if trades.is_empty() {
            return;
        }
        let mut conn = self.db.lock().unwrap();
        let tx = conn.transaction().unwrap();
        {
            let mut stmt = tx
                .prepare(
                    "INSERT INTO binance_trades(
                        portfolio_id, symbol, side, position_side, order_time,
                        order_update_time, executed_qty, avg_price, total_pnl
                    ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
                    ON CONFLICT(portfolio_id, symbol, side, position_side, order_time) DO UPDATE SET
                        order_update_time=excluded.order_update_time,
                        executed_qty=excluded.executed_qty,
                        avg_price=excluded.avg_price,
                        total_pnl=excluded.total_pnl",
                )
                .unwrap();
            for t in trades {
                let _ = stmt.execute(params![
                    portfolio_id,
                    t.symbol,
                    t.side,
                    t.position_side,
                    t.order_time,
                    t.order_update_time,
                    t.executed_qty,
                    t.avg_price,
                    t.total_pnl,
                ]);
            }
        }
        let _ = tx.commit();
    }

    pub fn replace_binance_trades(&self, portfolio_id: &str, trades: &[StoredBinanceTrade]) {
        let mut conn = self.db.lock().unwrap();
        let tx = conn.transaction().unwrap();
        let _ = tx.execute(
            "DELETE FROM binance_trades WHERE portfolio_id=?1",
            params![portfolio_id],
        );
        if !trades.is_empty() {
            let mut stmt = tx
                .prepare(
                    "INSERT INTO binance_trades(
                        portfolio_id, symbol, side, position_side, order_time,
                        order_update_time, executed_qty, avg_price, total_pnl
                    ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
                    ON CONFLICT(portfolio_id, symbol, side, position_side, order_time) DO UPDATE SET
                        order_update_time=excluded.order_update_time,
                        executed_qty=excluded.executed_qty,
                        avg_price=excluded.avg_price,
                        total_pnl=excluded.total_pnl",
                )
                .unwrap();
            for t in trades {
                let _ = stmt.execute(params![
                    portfolio_id,
                    t.symbol,
                    t.side,
                    t.position_side,
                    t.order_time,
                    t.order_update_time,
                    t.executed_qty,
                    t.avg_price,
                    t.total_pnl,
                ]);
            }
        }
        let _ = tx.commit();
    }

    pub fn binance_trades(&self, portfolio_id: &str) -> Vec<StoredBinanceTrade> {
        let conn = self.db.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT symbol, side, position_side, order_time, order_update_time, \
                 executed_qty, avg_price, total_pnl \
                 FROM binance_trades WHERE portfolio_id=?1 ORDER BY order_update_time",
            )
            .unwrap();
        stmt.query_map(params![portfolio_id], |r| {
            Ok(StoredBinanceTrade {
                symbol: r.get(0)?,
                side: r.get(1)?,
                position_side: r.get(2)?,
                order_time: r.get(3)?,
                order_update_time: r.get(4)?,
                executed_qty: r.get(5)?,
                avg_price: r.get(6)?,
                total_pnl: r.get(7)?,
            })
        })
        .unwrap()
        .filter_map(Result::ok)
        .collect()
    }

    pub fn binance_position_history_versions(
        &self,
        portfolio_id: &str,
    ) -> HashMap<String, (String, i64)> {
        let conn = self.db.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT position_id, status, update_time FROM binance_position_history \
                 WHERE portfolio_id=?1",
            )
            .unwrap();
        stmt.query_map(params![portfolio_id], |r| {
            Ok((r.get::<_, String>(0)?, (r.get::<_, String>(1)?, r.get::<_, i64>(2)?)))
        })
        .unwrap()
        .filter_map(Result::ok)
        .collect()
    }

    pub fn upsert_binance_position_history(
        &self,
        portfolio_id: &str,
        history: &[StoredPositionHistory],
    ) {
        if history.is_empty() {
            return;
        }
        let mut conn = self.db.lock().unwrap();
        let tx = conn.transaction().unwrap();
        {
            let mut stmt = tx
                .prepare(
                    "INSERT INTO binance_position_history(
                        portfolio_id, position_id, symbol, side, status, opened, closed, avg_cost, update_time
                    ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
                    ON CONFLICT(portfolio_id, position_id) DO UPDATE SET
                        status=excluded.status,
                        opened=excluded.opened,
                        closed=excluded.closed,
                        avg_cost=excluded.avg_cost,
                        update_time=excluded.update_time",
                )
                .unwrap();
            for h in history {
                let _ = stmt.execute(params![
                    portfolio_id,
                    h.position_id,
                    h.symbol,
                    h.side,
                    h.status,
                    h.opened,
                    h.closed,
                    h.avg_cost,
                    h.update_time,
                ]);
            }
        }
        let _ = tx.commit();
    }

    pub fn binance_position_history(&self, portfolio_id: &str) -> Vec<StoredPositionHistory> {
        let conn = self.db.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT position_id, symbol, side, status, opened, closed, avg_cost, update_time \
                 FROM binance_position_history WHERE portfolio_id=?1 ORDER BY update_time DESC",
            )
            .unwrap();
        stmt.query_map(params![portfolio_id], |r| {
            Ok(StoredPositionHistory {
                position_id: r.get(0)?,
                symbol: r.get(1)?,
                side: r.get(2)?,
                status: r.get(3)?,
                opened: r.get(4)?,
                closed: r.get(5)?,
                avg_cost: r.get(6)?,
                update_time: r.get(7)?,
            })
        })
        .unwrap()
        .filter_map(Result::ok)
        .collect()
    }

    pub fn prune_binance_snapshot(&self, portfolio_id: &str, cutoff_ms: i64) {
        let conn = self.db.lock().unwrap();
        let _ = conn.execute(
            "DELETE FROM binance_trades WHERE portfolio_id=?1 AND order_update_time < ?2",
            params![portfolio_id, cutoff_ms],
        );
        let _ = conn.execute(
            "DELETE FROM binance_position_history WHERE portfolio_id=?1 AND status='All Closed' \
             AND closed IS NOT NULL AND closed < ?2",
            params![portfolio_id, cutoff_ms],
        );
    }

    pub fn clear_binance_snapshot(&self, portfolio_id: &str) {
        let conn = self.db.lock().unwrap();
        let _ = conn.execute(
            "DELETE FROM binance_sync_state WHERE portfolio_id=?1",
            params![portfolio_id],
        );
        let _ = conn.execute(
            "DELETE FROM binance_trades WHERE portfolio_id=?1",
            params![portfolio_id],
        );
        let _ = conn.execute(
            "DELETE FROM binance_position_history WHERE portfolio_id=?1",
            params![portfolio_id],
        );
    }

    // ---- Hyperliquid wallets -------------------------------------------------

    pub fn track(&self, chat_id: i64, address: &str, label: &str) -> bool {
        let conn = self.db.lock().unwrap();
        let exists: Option<i64> = conn
            .query_row(
                "SELECT 1 FROM tracked WHERE chat_id=?1 AND address=?2",
                params![chat_id, address],
                |r| r.get(0),
            )
            .optional()
            .unwrap_or(None);
        conn.execute(
            "INSERT INTO tracked(chat_id, address, label) VALUES(?1,?2,?3) \
             ON CONFLICT(chat_id, address) DO UPDATE SET label=excluded.label",
            params![chat_id, address, label],
        )
        .expect("track failed");
        exists.is_none()
    }

    pub fn untrack(&self, chat_id: i64, wallet_or_label: &str) -> Vec<TrackedWallet> {
        let key = wallet_or_label.trim();
        let key_lower = key.to_lowercase();
        let conn = self.db.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT chat_id, address, label FROM tracked \
                 WHERE chat_id=?1 AND (address=?2 OR lower(label)=lower(?3))",
            )
            .unwrap();
        let removed: Vec<TrackedWallet> = stmt
            .query_map(params![chat_id, key_lower, key], |r| {
                Ok(TrackedWallet {
                    chat_id: r.get(0)?,
                    address: r.get(1)?,
                    label: r.get(2)?,
                })
            })
            .unwrap()
            .filter_map(Result::ok)
            .collect();
        drop(stmt);
        for w in &removed {
            let _ = conn.execute(
                "DELETE FROM tracked WHERE chat_id=?1 AND address=?2",
                params![chat_id, w.address],
            );
            let _ = conn.execute(
                "DELETE FROM muted_tickers WHERE chat_id=?1 AND target=?2",
                params![chat_id, w.address],
            );
            let _ = conn.execute(
                "DELETE FROM hl_chase_state WHERE chat_id=?1 AND address=?2",
                params![chat_id, w.address],
            );
        }
        removed
    }

    pub fn list_for_chat(&self, chat_id: i64) -> Vec<TrackedWallet> {
        let conn = self.db.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT chat_id, address, label FROM tracked WHERE chat_id=?1 ORDER BY created_at",
            )
            .unwrap();
        stmt.query_map(params![chat_id], |r| {
            Ok(TrackedWallet {
                chat_id: r.get(0)?,
                address: r.get(1)?,
                label: r.get(2)?,
            })
        })
        .unwrap()
        .filter_map(Result::ok)
        .collect()
    }

    pub fn all(&self) -> Vec<TrackedWallet> {
        let conn = self.db.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT chat_id, address, label FROM tracked")
            .unwrap();
        stmt.query_map([], |r| {
            Ok(TrackedWallet {
                chat_id: r.get(0)?,
                address: r.get(1)?,
                label: r.get(2)?,
            })
        })
        .unwrap()
        .filter_map(Result::ok)
        .collect()
    }

    pub fn label_taken(&self, chat_id: i64, label: &str, except_address: &str) -> bool {
        let conn = self.db.lock().unwrap();
        conn.query_row(
            "SELECT 1 FROM tracked WHERE chat_id=?1 AND lower(label)=lower(?2) AND address<>?3",
            params![chat_id, label, except_address],
            |r| r.get::<_, i64>(0),
        )
        .optional()
        .unwrap_or(None)
        .is_some()
    }

    // ---- Muted tickers & alert filters ---------------------------------------

    pub fn mute_ticker(&self, chat_id: i64, target: &str, ticker: &str) -> bool {
        let key = ticker.trim().to_uppercase();
        let conn = self.db.lock().unwrap();
        let changed = conn
            .execute(
                "INSERT OR IGNORE INTO muted_tickers(chat_id, target, ticker) VALUES(?1,?2,?3)",
                params![chat_id, target, key],
            )
            .unwrap_or(0);
        changed > 0
    }

    pub fn unmute_ticker(&self, chat_id: i64, target: &str, ticker: &str) -> bool {
        let key = ticker.trim().to_uppercase();
        let conn = self.db.lock().unwrap();
        let changed = conn
            .execute(
                "DELETE FROM muted_tickers WHERE chat_id=?1 AND target=?2 AND ticker=?3",
                params![chat_id, target, key],
            )
            .unwrap_or(0);
        changed > 0
    }

    pub fn muted_tickers(&self, chat_id: i64, target: &str) -> HashSet<String> {
        let conn = self.db.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT ticker FROM muted_tickers WHERE chat_id=?1 AND target=?2")
            .unwrap();
        stmt.query_map(params![chat_id, target], |r| r.get::<_, String>(0))
            .unwrap()
            .filter_map(Result::ok)
            .collect()
    }

    pub fn all_muted_for_chat(&self, chat_id: i64) -> BTreeMap<String, Vec<String>> {
        let conn = self.db.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT target, ticker FROM muted_tickers WHERE chat_id=?1 ORDER BY ticker")
            .unwrap();
        let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for row in stmt
            .query_map(params![chat_id], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .unwrap()
            .filter_map(Result::ok)
        {
            out.entry(row.0).or_default().push(row.1);
        }
        out
    }

    pub fn min_notional(&self, chat_id: i64) -> Decimal {
        let conn = self.db.lock().unwrap();
        let raw: Option<String> = conn
            .query_row(
                "SELECT min_notional FROM chat_settings WHERE chat_id=?1",
                params![chat_id],
                |r| r.get(0),
            )
            .optional()
            .unwrap_or(None);
        match raw.and_then(|s| Decimal::from_str(&s).ok()) {
            Some(v) if v > Decimal::ZERO => v,
            _ => Decimal::ZERO,
        }
    }

    pub fn set_min_notional(&self, chat_id: i64, amount: Decimal) {
        let val = if amount > Decimal::ZERO {
            amount.to_string()
        } else {
            "0".to_string()
        };
        let conn = self.db.lock().unwrap();
        let _ = conn.execute(
            "INSERT INTO chat_settings(chat_id, min_notional) VALUES(?1,?2) \
             ON CONFLICT(chat_id) DO UPDATE SET min_notional=excluded.min_notional",
            params![chat_id, val],
        );
    }

    // ---- Active Hyperliquid chase sessions (ephemeral, auto-pruned) ----------

    pub fn get_chase_state(
        &self,
        chat_id: i64,
        address: &str,
        coin: &str,
        idle_cutoff: f64,
        active_cutoff: Option<f64>,
    ) -> Option<Value> {
        let conn = self.db.lock().unwrap();
        let row: Option<(String, f64, i64)> = conn
            .query_row(
                "SELECT state_json, updated_at, active FROM hl_chase_state \
                 WHERE chat_id=?1 AND address=?2 AND coin=?3",
                params![chat_id, address, coin],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .unwrap_or(None);
        let (json_str, updated_at, active) = row?;
        let min_ts = match (active != 0, active_cutoff) {
            (true, Some(ac)) => ac,
            _ => idle_cutoff,
        };
        if updated_at < min_ts {
            return None;
        }
        serde_json::from_str(&json_str).ok()
    }

    pub fn save_chase_state(
        &self,
        chat_id: i64,
        address: &str,
        coin: &str,
        state: &Value,
        updated_at: f64,
        active: bool,
    ) {
        let conn = self.db.lock().unwrap();
        let json_str = serde_json::to_string(state).unwrap_or_else(|_| "{}".to_string());
        let _ = conn.execute(
            "INSERT INTO hl_chase_state(chat_id, address, coin, state_json, updated_at, active) \
             VALUES(?1,?2,?3,?4,?5,?6) \
             ON CONFLICT(chat_id, address, coin) DO UPDATE SET \
             state_json=excluded.state_json, updated_at=excluded.updated_at, active=excluded.active",
            params![chat_id, address, coin, json_str, updated_at, i64::from(active)],
        );
    }

    pub fn delete_chase_state(&self, chat_id: i64, address: &str, coin: &str) {
        let conn = self.db.lock().unwrap();
        let _ = conn.execute(
            "DELETE FROM hl_chase_state WHERE chat_id=?1 AND address=?2 AND coin=?3",
            params![chat_id, address, coin],
        );
    }

    pub fn prune_chase_states(&self, idle_cutoff: f64, active_cutoff: Option<f64>) -> usize {
        let conn = self.db.lock().unwrap();
        match active_cutoff {
            None => conn
                .execute(
                    "DELETE FROM hl_chase_state WHERE updated_at < ?1",
                    params![idle_cutoff],
                )
                .unwrap_or(0),
            Some(ac) => conn
                .execute(
                    "DELETE FROM hl_chase_state WHERE (active = 0 AND updated_at < ?1) \
                     OR (active = 1 AND updated_at < ?2)",
                    params![idle_cutoff, ac],
                )
                .unwrap_or(0),
        }
    }

    pub fn chase_state_count(&self) -> i64 {
        let conn = self.db.lock().unwrap();
        conn.query_row("SELECT COUNT(*) FROM hl_chase_state", [], |r| r.get(0))
            .unwrap_or(0)
    }

    pub fn chase_state_active_flag(&self, chat_id: i64, address: &str, coin: &str) -> Option<i64> {
        let conn = self.db.lock().unwrap();
        conn.query_row(
            "SELECT active FROM hl_chase_state WHERE chat_id=?1 AND address=?2 AND coin=?3",
            params![chat_id, address, coin],
            |r| r.get(0),
        )
        .optional()
        .unwrap_or(None)
    }
}
