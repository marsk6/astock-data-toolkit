"""Immutable local captures of upstream market activity responses."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from pathlib import Path
from typing import Any


def database_path(home: Path) -> Path:
    return Path(home) / "astock_data" / "market_activity" / "source-cache.sqlite"


class Cache:
    """Each attempt is a new row; failed attempts never replace an earlier capture."""

    def __init__(self, home: Path, readonly: bool = False):
        self.path = database_path(home)
        if readonly:
            if not self.path.is_file():
                raise FileNotFoundError(f"尚无市场活动采集库：{self.path}")
            self.db = sqlite3.connect(
                self.path.resolve().as_uri() + "?mode=ro", uri=True, timeout=30
            )
            self.db.execute("PRAGMA query_only=ON")
        else:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.db = sqlite3.connect(self.path, timeout=30)
        version = self.db.execute("PRAGMA user_version").fetchone()[0]
        if version not in (0, 1):
            self.db.close()
            raise ValueError(f"不支持的市场活动缓存版本：{version}")
        if not readonly:
            self.db.executescript("""
                CREATE TABLE IF NOT EXISTS captures (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                    capture_id TEXT NOT NULL UNIQUE,
                    dataset TEXT NOT NULL,
                    requested_date TEXT NOT NULL,
                    subject_code TEXT NOT NULL DEFAULT '',
                    subject_name TEXT NOT NULL DEFAULT '',
                    parent_capture_id TEXT,
                    started_at TEXT NOT NULL,
                    finished_at TEXT NOT NULL,
                    source TEXT NOT NULL,
                    endpoint TEXT NOT NULL,
                    provider_version TEXT NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('available','empty','invalid','error')),
                    row_count INTEGER,
                    columns_json TEXT,
                    records_json TEXT,
                    records_sha256 TEXT,
                    source_date_verified INTEGER NOT NULL DEFAULT 0,
                    coverage_verified INTEGER NOT NULL DEFAULT 0,
                    error_type TEXT NOT NULL DEFAULT '',
                    error_message TEXT NOT NULL DEFAULT '',
                    FOREIGN KEY(parent_capture_id) REFERENCES captures(capture_id)
                );
                CREATE INDEX IF NOT EXISTS captures_lookup
                    ON captures(dataset, requested_date, subject_code, parent_capture_id, sequence DESC);
                PRAGMA user_version=1;
            """)
            self.db.commit()
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("PRAGMA busy_timeout=30000")
        self.db.row_factory = sqlite3.Row

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        self.db.close()

    def add(
        self,
        *,
        dataset: str,
        requested_date: str,
        subject_code: str = "",
        subject_name: str = "",
        parent_capture_id: str | None = None,
        started_at: str,
        finished_at: str,
        endpoint: str,
        provider_version: str,
        status: str,
        columns: list[str] | None = None,
        records_json: str | None = None,
        row_count: int | None = None,
        error_type: str = "",
        error_message: str = "",
    ) -> dict[str, Any]:
        capture_id = uuid.uuid4().hex
        digest = (
            hashlib.sha256(records_json.encode("utf-8")).hexdigest()
            if records_json is not None
            else None
        )
        with self.db:
            self.db.execute(
                """INSERT INTO captures (
                    capture_id,dataset,requested_date,subject_code,subject_name,parent_capture_id,
                    started_at,finished_at,source,endpoint,provider_version,status,row_count,
                    columns_json,records_json,records_sha256,error_type,error_message
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    capture_id,
                    dataset,
                    requested_date,
                    subject_code,
                    subject_name,
                    parent_capture_id,
                    started_at,
                    finished_at,
                    "eastmoney_via_akshare",
                    endpoint,
                    provider_version,
                    status,
                    row_count,
                    json.dumps(columns, ensure_ascii=False)
                    if columns is not None
                    else None,
                    records_json,
                    digest,
                    error_type,
                    error_message,
                ),
            )
        return self.get(capture_id, include_records=False)

    def get(self, capture_id: str, include_records: bool = True) -> dict[str, Any]:
        row = self.db.execute(
            "SELECT * FROM captures WHERE capture_id=?", (capture_id,)
        ).fetchone()
        if row is None:
            raise KeyError(capture_id)
        return self._decode(row, include_records)

    def latest(
        self,
        dataset: str,
        requested_date: str,
        subject_code: str = "",
        parent_capture_id: str | None = None,
        available_only: bool = False,
        include_records: bool = True,
    ) -> dict[str, Any] | None:
        sql = """SELECT * FROM captures WHERE dataset=? AND requested_date=?
                 AND subject_code=? AND parent_capture_id IS ?"""
        if available_only:
            sql += " AND status='available'"
        sql += " ORDER BY sequence DESC LIMIT 1"
        row = self.db.execute(
            sql, (dataset, requested_date, subject_code, parent_capture_id)
        ).fetchone()
        return self._decode(row, include_records) if row else None

    @staticmethod
    def _decode(row: sqlite3.Row, include_records: bool) -> dict[str, Any]:
        result = dict(row)
        columns = result.pop("columns_json")
        payload = result.pop("records_json")
        result["columns"] = json.loads(columns) if columns is not None else None
        if include_records:
            if payload is None and (
                result["status"] == "available" or result["records_sha256"] is not None
            ):
                raise ValueError(f"采集记录校验失败：{result['capture_id']}")
            if payload is not None:
                digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
                if digest != result["records_sha256"]:
                    raise ValueError(f"采集记录校验失败：{result['capture_id']}")
                records = json.loads(payload)
                if not isinstance(records, list) or len(records) != result["row_count"]:
                    raise ValueError(f"采集记录行数校验失败：{result['capture_id']}")
                result["records"] = records
        return result
