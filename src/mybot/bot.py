from __future__ import annotations

import logging
import os
from dataclasses import dataclass

from aiogram import Bot, Dispatcher
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.enums import ParseMode
from apscheduler.schedulers.asyncio import AsyncIOScheduler

from .config import AppConfig
from .runner import Runner
from .store import Store

log = logging.getLogger(__name__)


@dataclass(slots=True)
class Deps:
    """命令处理器共享的运行时依赖。"""

    cfg: AppConfig
    runner: Runner
    store: Store
    scheduler: AsyncIOScheduler
    config_path: str = "config.toml"


def _resolve_proxy(cfg: AppConfig) -> str:
    return (
        cfg.telegram.proxy
        or os.environ.get("HTTPS_PROXY")
        or os.environ.get("https_proxy")
        or os.environ.get("ALL_PROXY")
        or ""
    )


def build_bot(cfg: AppConfig) -> Bot:
    proxy = _resolve_proxy(cfg)
    session = AiohttpSession(proxy=proxy, timeout=30) if proxy else AiohttpSession(timeout=30)
    if proxy:
        log.info("Telegram 走代理: %s", proxy)
    return Bot(
        token=cfg.telegram.bot_token,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
        session=session,
    )


def build_dispatcher(deps: Deps) -> Dispatcher:
    from .handlers import commands, errors

    dp = Dispatcher()
    dp.include_router(commands.build_router(deps))
    dp.include_router(errors.router)
    return dp
