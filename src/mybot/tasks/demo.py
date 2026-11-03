from __future__ import annotations

from ..registry import task
from ..models import TaskResult


@task("demo")
async def demo() -> TaskResult:
    """示例任务：验证「调度 → 执行 → 推送」链路。"""
    from datetime import datetime

    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    return TaskResult(
        title="🔔 demo 心跳",
        body=f"当前时间：<code>{now}</code>\n链路正常。",
    )
