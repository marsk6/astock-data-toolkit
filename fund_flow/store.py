"""Immutable fund-flow snapshots and durable, resumable source pages."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from pathlib import Path
from typing import Any


def database_path(home: Path) -> Path:
    return Path(home) / "astock_data" / "fund_flow" / "fund-flow.sqlite"


def encode(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False, default=str)


def checksum(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


class FlowStore:
    def __init__(self, home: Path, *, readonly: bool = False):
        self.path = database_path(home)
        if readonly:
            if not self.path.is_file():
                raise FileNotFoundError("尚无本地资金流记录")
            self.db = sqlite3.connect(self.path.resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
            self.db.execute("PRAGMA query_only=ON")
        else:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.db = sqlite3.connect(self.path, timeout=30)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA busy_timeout=30000")
        self.db.execute("PRAGMA foreign_keys=ON")
        version = self.db.execute("PRAGMA user_version").fetchone()[0]
        if version not in (0, 1):
            self.db.close()
            raise ValueError("不支持的资金流缓存版本")
        if not readonly:
            self.db.executescript("""
                CREATE TABLE IF NOT EXISTS batches (
                    batch_id TEXT PRIMARY KEY, trade_date TEXT NOT NULL,
                    started_at TEXT NOT NULL, finished_at TEXT,
                    status TEXT NOT NULL, message TEXT NOT NULL DEFAULT '',
                    provider_version TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS fund_flow_batches_day
                    ON batches(trade_date, started_at DESC);
                CREATE TABLE IF NOT EXISTS calendars (
                    trade_date TEXT PRIMARY KEY, captured_at TEXT NOT NULL,
                    source TEXT NOT NULL, payload TEXT NOT NULL, payload_sha256 TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS pages (
                    batch_id TEXT NOT NULL REFERENCES batches(batch_id),
                    market TEXT NOT NULL, page INTEGER NOT NULL, total INTEGER NOT NULL,
                    captured_at TEXT NOT NULL, payload TEXT NOT NULL, payload_sha256 TEXT NOT NULL,
                    PRIMARY KEY(batch_id, market, page)
                );
                CREATE TABLE IF NOT EXISTS snapshots (
                    snapshot_id TEXT PRIMARY KEY, batch_id TEXT NOT NULL REFERENCES batches(batch_id),
                    trade_date TEXT NOT NULL, saved_at TEXT NOT NULL, coverage TEXT NOT NULL,
                    metadata TEXT NOT NULL, payload TEXT NOT NULL, payload_sha256 TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS fund_flow_snapshots_day
                    ON snapshots(trade_date, saved_at DESC);
                CREATE TABLE IF NOT EXISTS rankings (
                    cache_key TEXT PRIMARY KEY, snapshot_id TEXT NOT NULL REFERENCES snapshots(snapshot_id),
                    rule_revision TEXT NOT NULL, saved_at TEXT NOT NULL,
                    payload TEXT NOT NULL, payload_sha256 TEXT NOT NULL
                );
                PRAGMA user_version=1;
            """)
            self.db.commit()

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        self.db.close()

    def begin(self, day: str, started_at: str, version: str, *, resume: bool) -> str:
        row = None
        if resume:
            row = self.db.execute(
                "SELECT batch_id FROM batches WHERE trade_date=? AND status IN ('running','partial','failed') "
                "ORDER BY started_at DESC, rowid DESC LIMIT 1", (day,)
            ).fetchone()
        batch = row["batch_id"] if row else uuid.uuid4().hex
        with self.db:
            if row:
                self.db.execute("UPDATE batches SET status='running', finished_at=NULL, message='' WHERE batch_id=?", (batch,))
            else:
                self.db.execute(
                    "INSERT INTO batches(batch_id,trade_date,started_at,status,provider_version) VALUES(?,?,?,?,?)",
                    (batch, day, started_at, "running", version),
                )
        return batch

    def pages(self, batch: str) -> dict[str, dict[int, dict[str, Any]]]:
        result: dict[str, dict[int, dict[str, Any]]] = {}
        for row in self.db.execute("SELECT * FROM pages WHERE batch_id=? ORDER BY market,page", (batch,)):
            if checksum(row["payload"]) != row["payload_sha256"]:
                raise ValueError("资金流采集分页校验失败")
            rows = json.loads(row["payload"])
            if not isinstance(rows, list):
                raise ValueError("资金流采集分页格式无效")  # noqa: TRY004 - invalid persisted data
            result.setdefault(row["market"], {})[row["page"]] = {
                "total": row["total"], "records": rows, "capturedAt": row["captured_at"]
            }
        return result

    def calendar(self, day: str) -> list[str] | None:
        row = self.db.execute("SELECT payload,payload_sha256 FROM calendars WHERE trade_date=?", (day,)).fetchone()
        if row is None:
            return None
        if checksum(row["payload"]) != row["payload_sha256"]:
            raise ValueError("资金流交易日历校验失败")
        result = json.loads(row["payload"])
        if not isinstance(result, list) or any(not isinstance(item, str) for item in result):
            raise ValueError("资金流交易日历格式无效")
        return result

    def save_calendar(self, day: str, captured_at: str, dates: list[str]) -> None:
        payload = encode(dates)
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO calendars(trade_date,captured_at,source,payload,payload_sha256) VALUES(?,?,?,?,?)",
                (day, captured_at, "新浪交易日历（经 AKShare）", payload, checksum(payload)),
            )

    def save_page(self, batch: str, market: str, page: int, total: int, rows: list, captured_at: str) -> None:
        payload = encode(rows)
        with self.db:
            self.db.execute(
                "INSERT INTO pages(batch_id,market,page,total,captured_at,payload,payload_sha256) VALUES(?,?,?,?,?,?,?)",
                (batch, market, page, total, captured_at, payload, checksum(payload)),
            )

    def finish(self, batch: str, status: str, finished_at: str, message: str = "") -> None:
        with self.db:
            self.db.execute(
                "UPDATE batches SET status=?,finished_at=?,message=? WHERE batch_id=?",
                (status, finished_at, message, batch),
            )

    def publish(self, batch: str, day: str, saved_at: str, coverage: str, metadata: dict, records: list) -> str:
        payload = encode(records)
        metadata_json = encode(metadata)
        snapshot_id = uuid.uuid4().hex
        with self.db:
            self.db.execute(
                "INSERT INTO snapshots(snapshot_id,batch_id,trade_date,saved_at,coverage,metadata,payload,payload_sha256) "
                "VALUES(?,?,?,?,?,?,?,?)",
                (snapshot_id, batch, day, saved_at, coverage, metadata_json, payload, checksum(payload + "\n" + metadata_json)),
            )
        return snapshot_id
