from __future__ import annotations

import logging
from zoneinfo import ZoneInfo

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger

from .config import AppConfig
from .runner import Runner

log = logging.getLogger(__name__)


def build_scheduler(cfg: AppConfig, runner: Runner) -> AsyncIOScheduler:
    tz = ZoneInfo(cfg.timezone)
    scheduler = AsyncIOScheduler(timezone=tz)
    _load_jobs(scheduler, cfg, runner, tz)
    return scheduler


def _load_jobs(scheduler: AsyncIOScheduler, cfg: AppConfig, runner: Runner, tz: ZoneInfo) -> None:
    for name, tcfg in cfg.tasks.items():
        if not tcfg.enabled:
            log.info("任务已禁用: %s", name)
            continue
        try:
            trigger = CronTrigger.from_crontab(tcfg.cron, timezone=tz)
        except ValueError as e:
            log.error("cron 表达式非法 [%s] %r: %s", name, tcfg.cron, e)
            continue

        scheduler.add_job(
            runner.run,
            trigger=trigger,
            args=[name, "cron"],
            id=name,
            name=name,
            replace_existing=True,
            misfire_grace_time=cfg.scheduler.misfire_grace_time,
            coalesce=cfg.scheduler.coalesce,
            max_instances=1,
        )
        log.info("已装载任务 %s cron=%r", name, tcfg.cron)


def reload_jobs(scheduler: AsyncIOScheduler, cfg: AppConfig, runner: Runner) -> None:
    """重读配置后重新装配 cron，不重启进程。"""
    tz = ZoneInfo(cfg.timezone)
    scheduler.remove_all_jobs()
    _load_jobs(scheduler, cfg, runner, tz)
