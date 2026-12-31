"""Collect the provider's post-close stock fund-flow pages without fabricating history."""

from __future__ import annotations

import datetime as dt
import math
import re
import time
from collections.abc import Callable
from decimal import Decimal, InvalidOperation
from typing import Any
from zoneinfo import ZoneInfo

from .store import FlowStore

CHINA = ZoneInfo("Asia/Shanghai")
SOURCE_URL = "https://push2.eastmoney.com/api/qt/clist/get"
MARKETS = {
    "SSE": ("m:1+t:2,m:1+t:23", re.compile(r"^6\d{5}$")),
    "SZSE": ("m:0+t:6,m:0+t:80", re.compile(r"^[03]\d{5}$")),
    "BSE": ("m:0+t:81+s:2048", re.compile(r"^[489]\d{5}$")),
}
PAGE_SIZE = 100


def now_china() -> dt.datetime:
    return dt.datetime.now(CHINA)


def iso(value: dt.datetime) -> str:
    if value.tzinfo is None:
        raise ValueError("采集时间必须包含时区")
    return value.astimezone(CHINA).isoformat(timespec="seconds")


def decimal_text(value: Any) -> str | None:
    if value is None or isinstance(value, bool) or value in ("", "-"):
        return None
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return str(number) if number.is_finite() else None


class EastmoneyProvider:
    """The same public fund-flow endpoint used by AKShare, with a BSE filter."""

    def __init__(self, timeout: float = 15):
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("请求超时必须大于零")
        import akshare
        try:
            from akshare.utils import http
        except ImportError:
            import requests as http

        self.ak = akshare
        self.http = http
        self.timeout = timeout
        self.version = str(getattr(akshare, "__version__", "unknown"))

    def calendar(self) -> list[str]:
        if hasattr(self.ak, "set_timeout"):
            self.ak.set_timeout(self.timeout)
        getter = getattr(self.ak, "calendar_trade_date_hist_sina", None) or getattr(self.ak, "tool_trade_date_hist_sina", None)
        if getter is None:
            raise ValueError("AKShare 未提供交易日历接口")
        frame = getter()
        if "trade_date" not in frame.columns:
            raise ValueError("交易日历缺少日期")
        return sorted({str(item)[:10] for item in frame["trade_date"].dropna().tolist()})

    def page(self, market: str, number: int) -> tuple[int, list[dict]]:
        params = {
            "fid": "f62", "po": "1", "pz": str(PAGE_SIZE), "pn": str(number),
            "np": "1", "fltt": "2", "invt": "2", "fs": MARKETS[market][0],
            "fields": "f12,f14,f2,f3,f62,f184,f124",
        }
        response = self.http.get(SOURCE_URL, params=params, timeout=self.timeout)
        response.raise_for_status()
        data = response.json(parse_float=Decimal).get("data")
        if not isinstance(data, dict):
            raise ValueError("来源未返回资金流列表")  # noqa: TRY004 - invalid external response
        total, rows = data.get("total"), data.get("diff")
        if isinstance(total, bool) or not isinstance(total, int) or total <= 0:
            raise ValueError("来源未返回有效的市场记录数")
        if isinstance(rows, dict):
            rows = list(rows.values())
        if not isinstance(rows, list) or not rows or any(not isinstance(row, dict) for row in rows):
            raise ValueError("来源分页为空或格式无效")
        expected = min(PAGE_SIZE, total - (number - 1) * PAGE_SIZE)
        if number > math.ceil(total / PAGE_SIZE) or len(rows) != expected:
            raise ValueError("来源分页数量无效")
        return total, rows


def _source_day(value: Any) -> str | None:
    try:
        if isinstance(value, bool):
            return None
        stamp = int(value)
        if stamp <= 0 or stamp > 10_000_000_000:
            return None
        return dt.datetime.fromtimestamp(stamp, CHINA).date().isoformat()
    except (ValueError, TypeError, OverflowError, OSError):
        return None


def _normalized(pages: dict, day: str) -> tuple[list[dict], dict]:
    records: list[dict] = []
    identities: set[tuple[str, str]] = set()
    markets: dict[str, dict] = {}
    for market, (_, pattern) in MARKETS.items():
        current = pages.get(market, {})
        totals = {value["total"] for value in current.values()}
        total = next(iter(totals)) if len(totals) == 1 else None
        expected = math.ceil(total / PAGE_SIZE) if total else None
        stats = {
            "expected": total, "pagesExpected": expected, "pagesLoaded": len(current),
            "observed": 0, "staleOrUnknownDate": 0, "invalid": 0,
            "missingNet": 0, "duplicates": 0,
            "pagesComplete": bool(expected and set(current) == set(range(1, expected + 1))),
        }
        for page in sorted(current):
            for raw in current[page]["records"]:
                code, name = raw.get("f12"), raw.get("f14")
                if not isinstance(code, str) or not pattern.fullmatch(code) or not isinstance(name, str) or not name.strip():
                    stats["invalid"] += 1
                    continue
                if _source_day(raw.get("f124")) != day:
                    stats["staleOrUnknownDate"] += 1
                    continue
                key = (market, code)
                if key in identities:
                    stats["duplicates"] += 1
                    continue
                identities.add(key)
                net = decimal_text(raw.get("f62"))
                if net is None:
                    stats["missingNet"] += 1
                records.append({
                    "exchange": market, "code": code, "name": name.strip(),
                    "close": decimal_text(raw.get("f2")), "change": decimal_text(raw.get("f3")),
                    "mainNet": net, "ratio": decimal_text(raw.get("f184")),
                    "sourceTime": str(raw.get("f124")),
                })
                stats["observed"] += 1
        markets[market] = stats
    return records, markets


def collect(
    store: FlowStore,
    provider: Any,
    *,
    resume: bool = False,
    refresh: bool = False,
    delay: float = 1.5,
    clock: Callable[[], dt.datetime] = now_china,
    sleep: Callable[[float], None] = time.sleep,
) -> dict:
    if not math.isfinite(delay) or delay < 0:
        raise ValueError("请求间隔必须是非负有限数")
    started = clock()
    if started.tzinfo is None:
        raise ValueError("采集时间必须包含时区")
    started = started.astimezone(CHINA)
    day = started.date().isoformat()
    if started.time() < dt.time(15, 5):
        raise ValueError("当日资金流需在北京时间 15:05 后采集")
    if started.weekday() >= 5:
        return {"status": "skipped", "date": day, "message": "周末无盘后资金流采集"}
    if not resume and not refresh:
        previous = store.db.execute(
            "SELECT s.snapshot_id FROM snapshots s JOIN batches b ON b.batch_id=s.batch_id "
            "WHERE s.trade_date=? AND b.status='available' ORDER BY s.saved_at DESC,s.rowid DESC LIMIT 1", (day,)
        ).fetchone()
        if previous:
            return {"status": "available", "date": day, "snapshotId": previous[0], "reused": True}
    batch = store.begin(day, iso(started), str(provider.version), resume=resume)
    try:
        calendar = store.calendar(day)
        new_calendar = calendar is None
        if calendar is None:
            calendar = provider.calendar()
            if not isinstance(calendar, list) or not calendar or any(
                not isinstance(item, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", item) for item in calendar
            ):
                raise ValueError("交易日历格式无效")
            if any(dt.date.fromisoformat(item).isoformat() != item for item in calendar):
                raise ValueError("交易日历日期无效")
            calendar = sorted(set(calendar))
        if not calendar or day < calendar[0] or day > calendar[-1]:
            raise ValueError("交易日历未覆盖当日")
        if new_calendar:
            store.save_calendar(day, iso(clock()), calendar)
        if day not in calendar:
            store.finish(batch, "skipped", iso(clock()), "当日不是交易日")
            return {"status": "skipped", "date": day, "message": "当日不是交易日", "batchId": batch}
    except Exception as exc:  # noqa: BLE001 - calendar providers use several exception types
        message = f"交易日历不可用：{type(exc).__name__}: {str(exc)[:180]}"
        store.finish(batch, "failed", iso(clock()), message)
        return {"status": "failed", "date": day, "batchId": batch, "message": message}
    pages = store.pages(batch)
    requested = 0
    problem = ""

    def fetch(market: str, page: int) -> bool:
        nonlocal requested, problem
        if clock().astimezone(CHINA).date().isoformat() != day:
            problem = "采集已跨日，保留当前日期的已采集分页"
            return False
        if requested and delay:
            sleep(delay)
        if clock().astimezone(CHINA).date().isoformat() != day:
            problem = "采集已跨日，保留当前日期的已采集分页"
            return False
        try:
            total, rows = provider.page(market, page)
            requested += 1
            expected = min(PAGE_SIZE, total - (page - 1) * PAGE_SIZE)
            if isinstance(total, bool) or not isinstance(total, int) or total <= 0 or len(rows) != expected:
                raise ValueError("来源分页记录数不完整")
            known = {item["total"] for item in pages.get(market, {}).values()}
            if known and known != {total}:
                problem = f"{market} 来源记录数发生变化，已停止本轮采集"
                return False
            store.save_page(batch, market, page, total, rows, iso(clock()))
            pages.setdefault(market, {})[page] = {"total": total, "records": rows, "capturedAt": iso(clock())}
            print(f"{market} 已保存第 {page} 页，来源共 {total} 条", flush=True)
            return True
        except Exception as exc:  # noqa: BLE001 - provider implementations use several network exception types
            problem = f"{market} 第 {page} 页采集失败：{type(exc).__name__}: {str(exc)[:180]}"
            return False

    for market in MARKETS:
        if 1 not in pages.get(market, {}) and not fetch(market, 1):
            break
    if not problem:
        pending = {}
        for market in MARKETS:
            total = pages[market][1]["total"]
            last = math.ceil(total / PAGE_SIZE)
            order = []
            left, right = 2, last
            while left <= right:
                order.append(right)
                right -= 1
                if left <= right:
                    order.append(left)
                    left += 1
            pending[market] = [page for page in order if page not in pages[market]]
        while not problem and any(pending.values()):
            for market in MARKETS:
                if pending[market] and not fetch(market, pending[market].pop(0)):
                    break

    records, markets = _normalized(pages, day)
    complete_pages = all(value["pagesComplete"] for value in markets.values())
    defects = sum(value["staleOrUnknownDate"] + value["invalid"] + value["missingNet"] + value["duplicates"] for value in markets.values())
    coverage = "unverified" if complete_pages and not defects else "partial"
    status = "available" if complete_pages and not problem else "partial"
    snapshot = None
    finished = iso(clock())
    if records:
        metadata = {
            "source": "东方财富", "sourceUrl": "https://data.eastmoney.com/zjlx/detail.html",
            "sourceDateVerified": True, "coverageVerified": False,
            "sourceDateBasis": "当天交易日历及各证券来源更新时间",
            "markets": markets, "requestedPages": requested, "message": problem,
            "providerVersion": str(provider.version), "batchId": batch,
        }
        snapshot = store.publish(batch, day, finished, coverage, metadata, records)
    else:
        status = "failed"
        problem = problem or "来源没有与当日交易日期匹配的有效记录"
    store.finish(batch, status, finished, problem)
    return {
        "status": status, "date": day, "snapshotId": snapshot, "batchId": batch,
        "coverage": coverage, "records": len(records), "markets": markets,
        "message": problem, "reused": False,
    }
