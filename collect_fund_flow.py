"""Collect or resume the current trading day's post-close fund-flow snapshot."""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from pathlib import Path

from fund_flow.collector import EastmoneyProvider, collect
from fund_flow.store import FlowStore


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="采集沪深京当日盘后个股资金流")
    parser.add_argument("--home", type=Path, default=Path(os.environ.get("ASTOCK_HOME") or Path(__file__).resolve().parent))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--resume", action="store_true", help="继续当日未完成的分页")
    mode.add_argument("--refresh", action="store_true", help="重新采集并保留已有快照")
    parser.add_argument("--delay", type=float, default=1.5, help="来源分页请求间隔秒数")
    parser.add_argument("--timeout", type=float, default=15, help="单次请求超时秒数")
    args = parser.parse_args(argv)
    try:
        with FlowStore(args.home.resolve()) as store:
            result = collect(store, EastmoneyProvider(args.timeout), resume=args.resume, refresh=args.refresh, delay=args.delay)
        print(json.dumps(result, ensure_ascii=False), flush=True)
        return 0 if result["status"] in {"available", "skipped"} else 1
    except (ValueError, OSError, sqlite3.Error) as exc:
        print(f"资金流采集未完成：{type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
