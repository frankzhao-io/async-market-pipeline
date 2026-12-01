"""Thread-safe SQLite WAL storage layer with batch persistence and DLQ support."""

from __future__ import annotations

import json
import sqlite3
import threading
from pathlib import Path
from typing import Dict, List, Optional

from .models import DeadLetterRecord, ProcessedSignal


class PipelineStore:
    """SQLite-backed store using WAL mode and batched writes."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self.db_path = str(db_path)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False, timeout=30.0)
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            cur = self._conn.cursor()
            if self.db_path != ":memory:":
                cur.execute("PRAGMA journal_mode=WAL;")
                cur.execute("PRAGMA synchronous=NORMAL;")
            cur.executescript(
                """
                CREATE TABLE IF NOT EXISTS signals (
                    event_id TEXT PRIMARY KEY,
                    event_type TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    signal_score REAL NOT NULL,
                    summary TEXT NOT NULL,
                    latency_ms REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_signals_symbol ON signals(symbol);
                CREATE TABLE IF NOT EXISTS dead_letters (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    error TEXT NOT NULL,
                    attempts INTEGER NOT NULL,
                    created_at TEXT NOT NULL DEFAULT (datetime('now'))
                );
                """
            )
            self._conn.commit()

    def insert_signals_batch(self, batch: List[ProcessedSignal]) -> int:
        """Persist a batch of processed signals atomically using executemany."""
        if not batch:
            return 0
        rows = [
            (
                s.event_id,
                s.event_type,
                s.symbol,
                s.timestamp,
                float(s.signal_score),
                s.summary,
                float(s.latency_ms),
            )
            for s in batch
        ]
        with self._lock:
            self._conn.executemany(
                """
                INSERT OR REPLACE INTO signals
                (event_id, event_type, symbol, timestamp, signal_score, summary, latency_ms)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
            self._conn.commit()
        return len(rows)

    def insert_dead_letter(self, event_id: str, payload: Dict, error: str, attempts: int) -> None:
        """Record a failed event into the Dead-Letter Queue table."""
        with self._lock:
            self._conn.execute(
                "INSERT INTO dead_letters (event_id, payload_json, error, attempts) VALUES (?, ?, ?, ?)",
                (event_id, json.dumps(payload), error, int(attempts)),
            )
            self._conn.commit()

    def list_signals(self, limit: int = 20, symbol: Optional[str] = None) -> List[ProcessedSignal]:
        """Return most recently inserted signals, optionally filtered by symbol."""
        sym_filter = symbol.strip().upper() if symbol and symbol.strip() else None
        with self._lock:
            if sym_filter:
                cur = self._conn.execute(
                    """
                    SELECT event_id, event_type, symbol, timestamp, signal_score, summary, latency_ms
                    FROM signals
                    WHERE UPPER(symbol) = ?
                    ORDER BY rowid DESC
                    LIMIT ?
                    """,
                    (sym_filter, limit),
                )
            else:
                cur = self._conn.execute(
                    """
                    SELECT event_id, event_type, symbol, timestamp, signal_score, summary, latency_ms
                    FROM signals
                    ORDER BY rowid DESC
                    LIMIT ?
                    """,
                    (limit,),
                )
            rows = cur.fetchall()
        return [
            ProcessedSignal(
                event_id=r[0],
                event_type=r[1],
                symbol=r[2],
                timestamp=r[3],
                signal_score=r[4],
                summary=r[5],
                latency_ms=r[6],
            )
            for r in rows
        ]

    def list_dead_letters(self, limit: int = 50) -> List[DeadLetterRecord]:
        """Return DLQ records ordered newest first."""
        with self._lock:
            cur = self._conn.execute(
                "SELECT id, event_id, payload_json, error, attempts, created_at FROM dead_letters ORDER BY id DESC LIMIT ?",
                (limit,),
            )
            rows = cur.fetchall()
        return [
            DeadLetterRecord(
                id=r[0],
                event_id=r[1],
                payload=json.loads(r[2]),
                error=r[3],
                attempts=r[4],
                created_at=r[5],
            )
            for r in rows
        ]

    def pop_all_dead_letters(self) -> List[Dict]:
        """Atomically fetch and clear all DLQ payloads for replay."""
        with self._lock:
            cur = self._conn.execute("SELECT payload_json FROM dead_letters ORDER BY id ASC")
            rows = cur.fetchall()
            self._conn.execute("DELETE FROM dead_letters")
            self._conn.commit()
        return [json.loads(r[0]) for r in rows]

    def counts(self) -> Dict[str, int]:
        """Return exact counts of persisted signals and DLQ entries."""
        with self._lock:
            sig_n = self._conn.execute("SELECT COUNT(*) FROM signals").fetchone()[0]
            dlq_n = self._conn.execute("SELECT COUNT(*) FROM dead_letters").fetchone()[0]
        return {"signals": int(sig_n), "dead_letters": int(dlq_n)}

    def clear_all(self) -> None:
        """Reset all stored signals and DLQ rows."""
        with self._lock:
            self._conn.execute("DELETE FROM signals")
            self._conn.execute("DELETE FROM dead_letters")
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()
