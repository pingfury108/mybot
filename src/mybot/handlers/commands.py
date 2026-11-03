from __future__ import annotations

from aiogram import Router
from aiogram.filters import BaseFilter, Command, CommandStart
from aiogram.types import Message, TelegramObject

from ..bot import Deps

HELP = """<b>mybot</b>
/list — 任务列表与下次执行时间
/run &lt;task&gt; — 立即执行（管理员）
/run &lt;task&gt; dry — 只回显不发送（管理员）
/status — 调度器状态与最近失败（管理员）
/last [task] — 最近运行记录
/reload — 重读 config.toml（管理员）"""


class AdminFilter(BaseFilter):
    def __init__(self, admins: set[int]) -> None:
        self.admins = admins

    async def __call__(self, event: TelegramObject) -> bool:
        user = getattr(event, "from_user", None)
        return user is not None and user.id in self.admins


def build_router(deps: Deps) -> Router:
    router = Router(name="commands")
    admin = AdminFilter(set(deps.cfg.telegram.admin_ids))

    @router.message(CommandStart())
    @router.message(Command("help"))
    async def cmd_help(msg: Message) -> None:
        await msg.answer(HELP)

    @router.message(Command("list"))
    async def cmd_list(msg: Message) -> None:
        lines = []
        for name, tcfg in deps.cfg.tasks.items():
            job = deps.scheduler.get_job(name)
            next_run = getattr(job, "next_run_time", None) if job else None
            nxt = next_run.strftime("%m-%d %H:%M") if next_run else "-"
            state = "✅" if job else "⏸"
            lines.append(f"{state} <code>{name}</code> <code>{tcfg.cron}</code> → {nxt}")
        await msg.answer("\n".join(lines) or "没有配置任何任务")

    @router.message(Command("run"), admin)
    async def cmd_run(msg: Message) -> None:
        args = (msg.text or "").split()[1:]
        if not args:
            await msg.answer("用法：/run &lt;task&gt; [dry]")
            return
        name, dry = args[0], len(args) > 1 and args[1] == "dry"
        if name not in deps.cfg.tasks:
            await msg.answer(f"未配置的任务：{name}")
            return
        await msg.answer(f"▶️ 开始执行 {name}")
        rec = await deps.runner.run(name, trigger="manual", dry_run=dry)
        icon = "✅" if rec.status == "ok" else "❌"
        text = f"{icon} {name} {rec.status} {rec.duration:.1f}s"
        if rec.error:
            text += f"\n<pre>{rec.error[:300]}</pre>"
        await msg.answer(text)

    @router.message(Command("status"), admin)
    async def cmd_status(msg: Message) -> None:
        lines = [
            f"调度器：{'运行中' if deps.scheduler.running else '已停止'}",
            f"已装载任务：{len(deps.scheduler.get_jobs())}",
            f"并发上限：{deps.cfg.scheduler.max_concurrency}",
        ]
        failures = deps.store.failures(3)
        if failures:
            lines.append("\n<b>最近失败</b>")
            lines += [f"· {r.task} {r.started_at} {r.status}" for r in failures]
        await msg.answer("\n".join(lines))

    @router.message(Command("last"))
    async def cmd_last(msg: Message) -> None:
        args = (msg.text or "").split()[1:]
        rows = deps.store.last(args[0] if args else None, limit=5)
        if not rows:
            await msg.answer("暂无记录")
            return
        lines = [
            f"{'✅' if r.status == 'ok' else '❌'} <code>{r.task}</code> "
            f"{r.started_at} {r.status} {r.duration:.1f}s"
            for r in rows
        ]
        await msg.answer("\n".join(lines))

    @router.message(Command("reload"), admin)
    async def cmd_reload(msg: Message) -> None:
        from ..config import load_config
        from ..scheduler import reload_jobs

        try:
            new_cfg = load_config(deps.config_path)
        except Exception as e:  # noqa: BLE001
            await msg.answer(f"❌ 配置读取失败：{e}")
            return
        deps.cfg = new_cfg
        deps.runner.update_config(new_cfg)
        reload_jobs(deps.scheduler, new_cfg, deps.runner)
        await msg.answer(f"♻️ 已重载，装载 {len(deps.scheduler.get_jobs())} 个任务")

    return router
