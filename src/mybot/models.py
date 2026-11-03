from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any


@dataclass(slots=True)
class TaskContext:
    """注入给任务函数的运行时上下文（签名里写了 ctx 参数才会传）。"""

    name: str
    options: dict[str, Any]
    timezone: str
    logger: logging.Logger
    store: Any  # Store，用 Any 避免循环导入
    dry_run: bool = False


@dataclass(slots=True)
class TaskResult:
    """任务产出。body 允许直接写 Telegram HTML（作者自行保证标签合法）。"""

    body: str = ""
    title: str = ""
    meta: dict = field(default_factory=dict)


@dataclass(slots=True)
class RunRecord:
    task: str
    trigger: str  # cron | manual
    status: str  # ok | error | timeout
    started_at: str  # ISO8601
    duration: float  # 任务执行耗时（不含推送）
    error: str = ""
    message_id: int | None = None
    notified: bool = False  # 是否成功送达 TG
