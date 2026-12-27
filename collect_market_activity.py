"""Collect provider pools or current concept membership into the local toolkit cache."""

from __future__ import annotations

import argparse
import json
import math
import os
import sqlite3
import sys
from pathlib import Path

from market_activity.collector import (
    POOL_ENDPOINTS,
    AkshareProvider,
    collect_concepts,
    collect_pools,
    now_china,
    post_close_date,
)
from market_activity.store import Cache, database_path


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(
        description="采集盘后股票池和概念成分到本地来源缓存"
    )
    result.add_argument(
        "--home",
        type=Path,
        default=Path(os.environ.get("ASTOCK_HOME") or Path(__file__).resolve().parent),
    )
    commands = result.add_subparsers(dest="command", required=True)
    pools = commands.add_parser("pools", help="按请求日期采集涨停、炸板和跌停池")
    pools.add_argument("--date", default=None, help="YYYY-MM-DD，默认为北京时间当日")
    pools.add_argument("--refresh", action="store_true", help="重新采集并保留已有版本")
    pools.add_argument("--delay", type=float, default=1.5, help="股票池请求间隔秒数")
    pools.add_argument("--timeout", type=float, default=15, help="上游请求超时秒数")
    concepts = commands.add_parser(
        "concepts", help="采集当前概念列表及成分；无法回填过去的成分"
    )
    concepts.add_argument("--refresh", action="store_true", help="采集新的概念列表版本")
    concepts.add_argument(
        "--max-boards", type=int, default=0, help="本次最多新请求的概念数，0 表示不限"
    )
    concepts.add_argument(
        "--delay", type=float, default=1.5, help="概念成分请求间隔秒数"
    )
    concepts.add_argument("--timeout", type=float, default=15, help="上游请求超时秒数")
    status = commands.add_parser("status", help="查看采集状态，不修改缓存")
    status.add_argument("--date", default=None, help="YYYY-MM-DD，默认为北京时间当日")
    return result


def status_for(cache: Cache, day: str) -> dict:
    pools = {}
    for dataset in POOL_ENDPOINTS:
        pools[dataset] = {
            "latest_attempt": cache.latest(dataset, day, include_records=False),
            "latest_available": cache.latest(
                dataset, day, available_only=True, include_records=False
            ),
        }
    list_attempt = cache.latest("concept_list", day, include_records=False)
    listing = cache.latest("concept_list", day, available_only=True)
    members = None
    if listing:
        counts = {
            "available": 0,
            "empty": 0,
            "invalid": 0,
            "error": 0,
            "not_attempted": 0,
        }
        failures = []
        for board in listing["records"]:
            entry = cache.latest(
                "concept_members",
                day,
                board["板块代码"],
                listing["capture_id"],
                include_records=False,
            )
            counts[entry["status"] if entry else "not_attempted"] += 1
            if entry and entry["status"] != "available":
                failures.append(
                    {
                        "code": board["板块代码"],
                        "name": board["板块名称"],
                        "status": entry["status"],
                        "error_type": entry["error_type"],
                        "error_message": entry["error_message"],
                    }
                )
        members = {
            "total": len(listing["records"]),
            "latest_attempts": counts,
            "failures": failures,
        }
        listing = {key: value for key, value in listing.items() if key != "records"}
    return {
        "date": day,
        "pools": pools,
        "concept_list_latest_attempt": list_attempt,
        "concept_list_latest_available": listing,
        "concept_members": members,
    }


def main(argv=None) -> int:
    args = parser().parse_args(argv)
    home = args.home.resolve()
    try:
        if args.command == "status":
            day = args.date or now_china().date().isoformat()
            # The same date parser is used, but status can be read before the close.
            from datetime import date

            parsed = date.fromisoformat(day)
            if parsed.isoformat() != day:
                raise ValueError("日期必须为 YYYY-MM-DD")
            if not database_path(home).is_file():
                print(
                    json.dumps({"date": day, "status": "no_cache"}, ensure_ascii=False)
                )
                return 0
            with Cache(home, readonly=True) as cache:
                result = status_for(cache, day)
        else:
            if not math.isfinite(args.timeout) or args.timeout <= 0:
                raise ValueError("请求超时必须是大于零的有限数")
            if not math.isfinite(args.delay) or args.delay < 0:
                raise ValueError("请求间隔必须为非负的有限数")
            if args.command == "pools":
                day = post_close_date(args.date or now_china().date().isoformat())
            else:
                if args.max_boards < 0 or args.delay < 0:
                    raise ValueError("采集数量与请求间隔不能为负数")
                post_close_date(now_china().date().isoformat())
            provider = AkshareProvider(timeout=args.timeout)
            with Cache(home) as cache:
                if args.command == "pools":
                    result = collect_pools(
                        cache, provider, day, refresh=args.refresh, delay=args.delay
                    )
                else:
                    result = collect_concepts(
                        cache,
                        provider,
                        refresh=args.refresh,
                        max_boards=args.max_boards,
                        delay=args.delay,
                    )
        print(json.dumps(result, ensure_ascii=False))
        return 0 if args.command == "status" or result["status"] == "available" else 1
    except (OSError, ValueError, sqlite3.Error) as exc:
        print(f"采集未完成：{type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
