from __future__ import annotations

from ..models import TaskResult
from ..registry import task


@task("daily_report")
def daily_report() -> TaskResult:
    """日报模板：把 fetch_xxx() 换成你的真实数据源。"""
    rows = {"待接入": "0"}

    body = "\n".join(f"· {k}：<b>{v}</b>" for k, v in rows.items())
    return TaskResult(title="📊 今日概览", body=body)
