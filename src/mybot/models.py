from __future__ import annotations

from dataclasses import dataclass, field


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
    duration: float
    error: str = ""
    message_id: int | None = None
