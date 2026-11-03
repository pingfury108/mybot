from __future__ import annotations

import importlib
import pkgutil
from collections.abc import Callable
from typing import Any

TaskFunc = Callable[..., Any]

_TASKS: dict[str, TaskFunc] = {}


def task(name: str) -> Callable[[TaskFunc], TaskFunc]:
    """把函数注册为可调度任务。同步、异步函数都支持。"""

    def deco(fn: TaskFunc) -> TaskFunc:
        if name in _TASKS:
            raise ValueError(f"任务名重复: {name}")
        _TASKS[name] = fn
        return fn

    return deco


def get_task(name: str) -> TaskFunc | None:
    return _TASKS.get(name)


def task_names() -> list[str]:
    return sorted(_TASKS)


def autodiscover() -> None:
    """导入 mybot.tasks 包下所有模块，触发 @task 注册。"""
    from . import tasks as pkg

    for mod in pkgutil.iter_modules(pkg.__path__):
        if mod.name.startswith("_"):
            continue
        importlib.import_module(f"{pkg.__name__}.{mod.name}")
