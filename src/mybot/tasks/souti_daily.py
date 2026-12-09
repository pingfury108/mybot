"""souti 使用日报：每天 report_hour 点推昨日概况，送达前自动重试。

自门控设计：cron 高频触发（每 10 分钟），任务内部用 kv 里的
`souti_daily:sent` 记录「哪个日期的日报已确认送达」。未送达则每次触发都重试，
直到 Telegram 确认收到（on_delivered）为止——进程重启、错过 9 点、TG 瞬断
都不会让日报消失，最多迟到。
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from ..models import TaskContext, TaskResult
from ..notifier import esc
from ..registry import task
from .souti_watch import STATE_KEY, _fmt_duration, _is_healthy, _zyb, fetch_status

SENT_KEY = "souti_daily:sent"


def due_for(now_hour: int, report_hour: int, sent: dict, target_date: str) -> bool:
    """今天该不该发（或重发）日报。纯函数。"""
    if now_hour < report_hour:
        return False
    if sent and sent.get("date") == target_date:
        return not bool(sent.get("notified"))  # 已发过且确认送达 → 不再发；否则重试
    return True


def _provider_line(name: str, day: dict) -> str:
    """其他 provider 的日报行。"""
    if not day.get("samples"):
        return f"{name:<9} （无采样）"
    icon = "✅" if day.get("bad_samples", 0) == 0 else "⚠️"
    rate = (day["samples"] - day["bad_samples"]) / day["samples"] * 100
    errs = sum(
        int(day.get(k) or 0) for k in ("err_other", "err_timeout", "err_network",
                                       "err_protocol", "err_verification", "err_auth")
    )
    extra = f" · 错误 {errs}" if errs else ""
    return f"{name:<9} {icon} 搜题 <b>{day.get('searches', 0)}</b> · 健康 {rate:.1f}%{extra}"


def render_daily(
    day: dict,
    snap: dict[str, Any] | None,
    base_url: str,
    late: bool = False,
    other_days: dict[str, dict] | None = None,
) -> TaskResult:
    date = str(day.get("date") or "-")
    samples = int(day.get("samples") or 0)
    bad = int(day.get("bad_samples") or 0)
    searches = int(day.get("searches") or 0)

    title = f"📊 souti 日报 · {date[5:]}" if len(date) >= 10 else "📊 souti 日报"
    if late:
        title += "（迟到）"
    head = f"<code>{esc(base_url)}</code>"

    if not samples:
        body = (
            f"{head}\n\n昨日无采样数据（监控未运行或服务整日不可达）。\n"
            "👉 若 bot 当时在运行，说明探测一直失败，查日志"
        )
        return TaskResult(title=title, body=body)

    lines = [
        head,
        "",
        f"搜题      <b>{searches}</b> 次 · ok {day.get('ok', 0)} · 降级 {day.get('degraded', 0)}"
        f" · 身份错误 {day.get('err_identity', 0)} · 其他 {day.get('err_other', 0)}",
    ]
    if day.get("max_latency"):
        lines.append(f"延迟      最高 {day['max_latency']}ms")
    lines.append(f"健康      <b>{(samples - bad) / samples * 100:.1f}%</b>（异常 {bad} / {samples} 次采样）")
    if day.get("stale_samples") or day.get("probe_fail"):
        lines.append(
            f"采样      其中无流量 {day.get('stale_samples', 0)} · 探测失败 {day.get('probe_fail', 0)}"
        )

    if snap is not None:
        zyb = _zyb(snap)
        identity = zyb.get("identity") or {}
        last_search = zyb.get("last_search") or {}
        lines.append(
            f"身份      <code>{esc(str(identity.get('token10_masked') or '-'))}</code>"
            f"  vc={esc(str(identity.get('vc') or '-'))} ({esc(str(identity.get('vcname') or '-'))})"
        )
        if last_search.get("at"):
            lines.append(
                f"当前      {'健康' if _is_healthy(snap) else '不健康'}"
                f" · 最近搜题 {esc(str(last_search.get('outcome') or '-'))}"
            )
        uptime = snap.get("uptime_s")
        if uptime is not None:
            lines.append(f"服务      uptime {_fmt_duration(int(uptime))}")

    if searches == 0:
        lines += ["", "<i>昨日没有任何搜题记录</i>"]

    for pname, b in sorted((other_days or {}).items()):
        if lines and lines[-1] != "":
            pass
        lines.append(_provider_line(pname, b))

    return TaskResult(title=title, body="\n".join(lines))


@task("souti_daily")
async def souti_daily(ctx: TaskContext) -> TaskResult | None:
    opts = ctx.options
    base_url = str(opts.get("base_url") or "").strip()
    if not base_url:
        raise ValueError("souti_daily 缺少 options.base_url")
    report_hour = int(opts.get("report_hour", 9))
    window_days_data_key = STATE_KEY

    now_t = ctx.store.get_state(SENT_KEY) or {}
    today = ctx.store.get_state(window_days_data_key) or {}

    from datetime import datetime, timezone
    from zoneinfo import ZoneInfo

    now = datetime.now(ZoneInfo(ctx.timezone))
    target_date = (now - timedelta(days=1)).strftime("%Y-%m-%d")

    if not due_for(now.hour, report_hour, now_t, target_date):
        return None

    day = today.get("yesterday") or {}
    day_for_target = day if day.get("date") == target_date else {"date": target_date, "samples": 0}
    other_days = {
        name: (b or {}) if (b or {}).get("date") == target_date else {"date": target_date, "samples": 0}
        for name, b in (today.get("prov_yesterday") or {}).items()
    }

    snap: dict[str, Any] | None = None
    try:  # 当前探测失败不该导致日报发不出去
        snap = await fetch_status(base_url, float(opts.get("timeout_s", 5)))
    except Exception as e:  # noqa: BLE001
        ctx.logger.warning("日报附带快照失败: %s", e)

    late = now.hour > report_hour
    ctx.logger.info(
        "souti 日报 %s：%s，采样 %s 次",
        target_date,
        "有数据" if day_for_target.get("samples") else "无数据",
        day_for_target.get("samples", 0),
    )
    result = render_daily(day_for_target, snap, base_url, late, other_days)

    def _mark(_msg_id: int | None) -> None:
        ctx.store.set_state(SENT_KEY, {"date": target_date, "notified": True})

    result.on_delivered = _mark
    return result
