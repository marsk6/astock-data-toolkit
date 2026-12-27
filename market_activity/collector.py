"""Collect post-close provider pools and point-in-time concept snapshots.

The stored records are AKShare's returned tables, not the original HTTP
response. A non-empty table is not evidence of complete market coverage or a
verified source date; both remain explicitly unverified in the cache.
"""

from __future__ import annotations

import math
import re
import time
from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
from datetime import time as clock_time

import pandas as pd

from .store import Cache

CHINA = timezone(timedelta(hours=8))
STOCK_CODE = re.compile(r"^[0-9]{6}$")
CONCEPT_CODE = re.compile(r"^BK[0-9]+$")
POOL_ENDPOINTS = {
    "limit_up": (
        "stock_zt_pool_em",
        "https://quote.eastmoney.com/ztb/detail#type=ztgc",
    ),
    "broken_limit": (
        "stock_zt_pool_zbgc_em",
        "https://quote.eastmoney.com/ztb/detail#type=zbgc",
    ),
    "limit_down": (
        "stock_zt_pool_dtgc_em",
        "https://quote.eastmoney.com/ztb/detail#type=dtgc",
    ),
}
CONCEPT_LIST_ENDPOINT = (
    "https://quote.eastmoney.com/center/boardlist.html#concept_board"
)
CONCEPT_MEMBERS_ENDPOINT = "https://quote.eastmoney.com/center/boardlist.html"


def now_china() -> datetime:
    return datetime.now(CHINA)


def iso_now(clock: Callable[[], datetime]) -> str:
    value = clock()
    if value.tzinfo is None:
        raise ValueError("采集时间必须包含时区")
    return value.astimezone(CHINA).isoformat(timespec="microseconds")


def observed_date(clock: Callable[[], datetime]) -> str:
    value = clock()
    if value.tzinfo is None:
        raise ValueError("采集时间必须包含时区")
    return value.astimezone(CHINA).date().isoformat()


def post_close_date(value: str, clock: Callable[[], datetime] = now_china) -> str:
    try:
        parsed = date.fromisoformat(value)
    except (TypeError, ValueError) as exc:
        raise ValueError("日期必须为 YYYY-MM-DD") from exc
    if parsed.isoformat() != value:
        raise ValueError("日期必须为 YYYY-MM-DD")
    now = clock()
    if now.tzinfo is None:
        raise ValueError("采集时间必须包含时区")
    now = now.astimezone(CHINA)
    if parsed > now.date():
        raise ValueError("不能采集未来日期")
    if parsed == now.date() and now.time() < clock_time(15, 0):
        raise ValueError("当日盘后数据需在北京时间 15:00 后采集")
    return parsed.isoformat()


class AkshareProvider:
    def __init__(self, timeout: float = 15):
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("请求超时必须是大于零的有限数")
        import akshare as ak

        self.ak = ak
        self.version = str(getattr(ak, "__version__", "unknown"))
        if hasattr(ak, "set_timeout"):
            ak.set_timeout(timeout)

    def pool(self, dataset: str, day: str):
        return getattr(self.ak, POOL_ENDPOINTS[dataset][0])(date=day.replace("-", ""))

    def concept_list(self):
        getter = self.ak.stock_board_concept_name_em
        # Recent AKShare releases memoize the underlying list in-process.
        # This method is called only for a new capture or an explicit refresh.
        cached = getattr(getter, "__globals__", {}).get("__stock_board_concept_name_em")
        if callable(getattr(cached, "cache_clear", None)):
            cached.cache_clear()
        return getter()

    def concept_members(self, code: str):
        # Passing the stable board code avoids an additional list lookup.
        return self.ak.stock_board_concept_cons_em(symbol=code)


def validate_frame(dataset: str, frame) -> tuple[list[str], str, int, str]:
    if not isinstance(frame, pd.DataFrame):
        return [], "", 0, "来源返回的结果不是表格"
    columns = list(frame.columns)
    if any(not isinstance(item, str) for item in columns) or len(set(columns)) != len(
        columns
    ):
        return [str(item) for item in columns], "", len(frame), "来源字段名无效或重复"
    records_json = frame.to_json(
        orient="records", force_ascii=False, double_precision=15, date_format="iso"
    )
    if frame.empty:
        return columns, records_json, 0, "来源返回空表，无法确认无数据或覆盖范围"
    code_field, name_field, code_pattern = (
        ("板块代码", "板块名称", CONCEPT_CODE)
        if dataset == "concept_list"
        else ("代码", "名称", STOCK_CODE)
    )
    if not {code_field, name_field}.issubset(columns):
        return (
            columns,
            records_json,
            len(frame),
            f"来源缺少必需字段：{code_field}、{name_field}",
        )
    codes = frame[code_field].tolist()
    names = frame[name_field].tolist()
    if any(
        not isinstance(code, str) or not code_pattern.fullmatch(code) for code in codes
    ):
        return columns, records_json, len(frame), f"来源字段 {code_field} 存在无效代码"
    if len(set(codes)) != len(codes):
        return columns, records_json, len(frame), f"来源字段 {code_field} 存在重复代码"
    if any(not isinstance(name, str) or not name.strip() for name in names):
        return columns, records_json, len(frame), f"来源字段 {name_field} 存在空名称"
    return columns, records_json, len(frame), ""


def capture(
    cache: Cache,
    *,
    dataset: str,
    requested_date: str,
    endpoint: str,
    provider_version: str,
    fetch: Callable,
    subject_code: str = "",
    subject_name: str = "",
    parent_capture_id: str | None = None,
    refresh: bool = False,
    clock: Callable[[], datetime] = now_china,
) -> dict:
    previous = cache.latest(
        dataset, requested_date, subject_code, parent_capture_id, include_records=False
    )
    if previous and previous["status"] == "available" and not refresh:
        cache.get(previous["capture_id"], include_records=True)
        return {**previous, "reused": True}
    started_at = iso_now(clock)
    try:
        frame = fetch()
    except Exception as exc:  # noqa: BLE001 - upstream libraries use provider-specific exceptions
        limited = "ratelimit" in type(exc).__name__.lower() or "429" in str(exc)
        stored = cache.add(
            dataset=dataset,
            requested_date=requested_date,
            subject_code=subject_code,
            subject_name=subject_name,
            parent_capture_id=parent_capture_id,
            started_at=started_at,
            finished_at=iso_now(clock),
            endpoint=endpoint,
            provider_version=provider_version,
            status="error",
            error_type=type(exc).__name__,
            error_message="来源限流，已停止本轮请求"
            if limited
            else "来源请求失败，请检查网络和供应商状态",
        )
        return {**stored, "reused": False}
    try:
        columns, records_json, count, problem = validate_frame(dataset, frame)
    except Exception as exc:  # noqa: BLE001 - preserve an invalid attempt for unexpected source types
        columns, records_json, count = [], "", None
        problem = f"来源表格无法序列化：{type(exc).__name__}"
    finished_at = iso_now(clock)
    if dataset in {"concept_list", "concept_members"} and (
        started_at[:10] != requested_date or finished_at[:10] != requested_date
    ):
        problem = "概念数据采集跨日，不能作为原日期的成分记录"
    status = (
        "available"
        if not problem
        else "empty"
        if isinstance(frame, pd.DataFrame) and frame.empty
        else "invalid"
    )
    stored = cache.add(
        dataset=dataset,
        requested_date=requested_date,
        subject_code=subject_code,
        subject_name=subject_name,
        parent_capture_id=parent_capture_id,
        started_at=started_at,
        finished_at=finished_at,
        endpoint=endpoint,
        provider_version=provider_version,
        status=status,
        columns=columns,
        records_json=records_json or None,
        row_count=count,
        error_type="DataValidationError" if problem else "",
        error_message=problem,
    )
    return {**stored, "reused": False}


def collect_pools(
    cache: Cache,
    provider,
    day: str,
    *,
    refresh: bool = False,
    delay: float = 1.5,
    clock=now_china,
    sleep=time.sleep,
) -> dict:
    if not math.isfinite(delay) or delay < 0:
        raise ValueError("请求间隔必须为非负的有限数")
    day = post_close_date(day, clock)
    results = {}
    stopped = ""
    attempted = 0
    for dataset, (_, endpoint) in POOL_ENDPOINTS.items():
        previous = cache.latest(dataset, day, include_records=False)
        will_request = refresh or not previous or previous["status"] != "available"
        if will_request and attempted and delay:
            sleep(delay)
        results[dataset] = capture(
            cache,
            dataset=dataset,
            requested_date=day,
            endpoint=endpoint,
            provider_version=provider.version,
            fetch=lambda key=dataset: provider.pool(key, day),
            refresh=refresh,
            clock=clock,
        )
        attempted += not results[dataset]["reused"]
        if results[dataset]["error_message"] == "来源限流，已停止本轮请求":
            stopped = "来源限流"
            break
    return {
        "date": day,
        "status": "available"
        if len(results) == len(POOL_ENDPOINTS)
        and all(x["status"] == "available" for x in results.values())
        else "partial",
        "pools": results,
        "stopped": stopped,
        "source_date_verified": False,
        "coverage_verified": False,
    }


def collect_concepts(
    cache: Cache,
    provider,
    *,
    refresh: bool = False,
    max_boards: int = 0,
    delay: float = 1.5,
    clock=now_china,
    sleep=time.sleep,
) -> dict:
    if max_boards < 0 or not math.isfinite(delay) or delay < 0:
        raise ValueError("采集数量和请求间隔必须为非负有限数")
    day = post_close_date(observed_date(clock), clock)
    listing = capture(
        cache,
        dataset="concept_list",
        requested_date=day,
        endpoint=CONCEPT_LIST_ENDPOINT,
        provider_version=provider.version,
        fetch=provider.concept_list,
        refresh=refresh,
        clock=clock,
    )
    if listing["status"] != "available":
        return {
            "date": day,
            "status": "unavailable",
            "list": listing,
            "available": 0,
            "total": None,
        }
    list_id = listing["capture_id"]
    boards = cache.get(list_id)["records"]
    attempted, consecutive_errors, stopped = 0, 0, ""
    for board in boards:
        code, name = board["板块代码"], board["板块名称"]
        previous = cache.latest(
            "concept_members", day, code, list_id, include_records=False
        )
        if previous and previous["status"] == "available":
            cache.get(previous["capture_id"], include_records=True)
            continue
        if max_boards and attempted >= max_boards:
            stopped = "已达到本次采集数量上限"
            break
        if observed_date(clock) != day:
            stopped = "已跨日，剩余成分需在新日期重新采集"
            break
        if delay:
            sleep(delay)
        if observed_date(clock) != day:
            stopped = "已跨日，剩余成分需在新日期重新采集"
            break
        outcome = capture(
            cache,
            dataset="concept_members",
            requested_date=day,
            endpoint=CONCEPT_MEMBERS_ENDPOINT,
            provider_version=provider.version,
            fetch=lambda key=code: provider.concept_members(key),
            subject_code=code,
            subject_name=name,
            parent_capture_id=list_id,
            clock=clock,
        )
        attempted += 1
        consecutive_errors = (
            consecutive_errors + 1 if outcome["status"] != "available" else 0
        )
        if outcome["error_message"] == "来源限流，已停止本轮请求":
            stopped = "来源限流"
            break
        if consecutive_errors >= 3:
            stopped = "连续三次采集失败"
            break
    completed = 0
    for board in boards:
        latest = cache.latest(
            "concept_members", day, board["板块代码"], list_id, include_records=False
        )
        if latest and latest["status"] == "available":
            cache.get(latest["capture_id"], include_records=True)
            completed += 1
    return {
        "date": day,
        "status": "available" if completed == len(boards) else "partial",
        "list": listing,
        "available": completed,
        "total": len(boards),
        "attempted": attempted,
        "remaining": len(boards) - completed,
        "stopped": stopped,
        "source_date_verified": False,
        "coverage_verified": False,
    }
