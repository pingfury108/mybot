from __future__ import annotations

import os
import tomllib
from pathlib import Path
from typing import Any, Literal

from dotenv import load_dotenv
from pydantic import BaseModel, Field

ENV_PREFIX = "env:"


class TelegramConfig(BaseModel):
    bot_token: str
    admin_ids: list[int] = Field(default_factory=list)
    parse_mode: str = "HTML"
    default_chat_id: int
    proxy: str = ""  # 留空则读环境变量 HTTPS_PROXY/https_proxy


class SchedulerConfig(BaseModel):
    max_concurrency: int = 2
    misfire_grace_time: int = 300
    coalesce: bool = True


class TaskConfig(BaseModel):
    cron: str
    enabled: bool = True
    timeout: float = 300
    on_error: Literal["notify", "silent"] = "notify"
    description: str = ""
    chat_id: int | None = None
    thread_id: int | None = None
    options: dict[str, Any] = Field(default_factory=dict)  # 任务私有参数


class AppConfig(BaseModel):
    timezone: str = "Asia/Shanghai"
    log_level: str = "INFO"
    db_path: str = "data/mybot.db"
    telegram: TelegramConfig
    scheduler: SchedulerConfig = Field(default_factory=SchedulerConfig)
    tasks: dict[str, TaskConfig] = Field(default_factory=dict)


def _resolve_env(value: str) -> str:
    if not value.startswith(ENV_PREFIX):
        return value
    key = value[len(ENV_PREFIX) :]
    resolved = os.environ.get(key)
    if not resolved:
        raise RuntimeError(f"环境变量 {key} 未设置（config.toml 中引用为 {value}）")
    return resolved


def load_config(path: str | Path = "config.toml") -> AppConfig:
    env_file = Path(".env")
    if env_file.exists():
        load_dotenv(env_file, override=False)
    raw = tomllib.loads(Path(path).read_text(encoding="utf-8"))
    token = raw.get("telegram", {}).get("bot_token", "")
    if token:
        raw["telegram"]["bot_token"] = _resolve_env(token)
    return AppConfig.model_validate(raw)
