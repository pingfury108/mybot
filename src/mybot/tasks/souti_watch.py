"""souti 服务健康巡检：定时探测 /status，按档位变化推送。

档位：
  ok      —— 健康
  warn    —— 上游抖动/降级信号
  crit    —— 服务侧确定异常（含连接被拒绝、identity 失效）
  unknown —— 本机网络问题导致探测不可用（不冒充服务故障）
"""

from __future__ import annotations

import errno
import time
from typing import Any

import aiohttp

from ..models import TaskContext, TaskResult
from ..notifier import esc
from ..registry import task

STATE_KEY = "souti:state"
LEVEL_ORDER = {"ok": 0, "warn": 1, "unknown": 2, "crit": 3}
BAD_OUTCOMES = ("degraded", "upstream_error", "network_error")
ALERTED = ("warn", "crit", "unknown")


async def fetch_status(base_url: str, timeout: float = 5.0) -> dict[str, Any]:
    url = base_url.rstrip("/") + "/status"
    # 内网直连：trust_env=False 保证不吃环境变量里的 HTTP(S)_PROXY
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=timeout), trust_env=False
    ) as session:
        async with session.get(url) as resp:
            resp.raise_for_status()
            return await resp.json()


def classify_error(exc: BaseException) -> str:
    """service = 服务侧确定异常；network = 本机/链路问题。"""
    if isinstance(exc, aiohttp.ClientResponseError):
        return "service"
    if isinstance(exc, aiohttp.ClientConnectorError):
        cause = exc.os_error
        if isinstance(cause, OSError) and cause.errno == errno.ECONNREFUSED:
            return "service"  # 端口通、进程没起
        return "network"  # EHOSTUNREACH / ENETUNREACH / 路由问题
    return "network"


def _zyb(snap: dict[str, Any] | None) -> dict[str, Any]:
    return ((snap or {}).get("providers") or {}).get("zyb") or {}


def _is_healthy(snap: dict[str, Any] | None) -> bool:
    if snap is None:
        return False
    return bool(snap.get("healthy", True)) and bool(_zyb(snap).get("healthy", True))


def evaluate(
    snap: dict[str, Any] | None,
    prev_snap: dict[str, Any] | None,
    streak: int,
    alert_after: int,
    fail_kind: str = "network",
) -> tuple[str, list[str]]:
    """纯函数：快照 → (档位, 原因列表)。"""
    if snap is None:
        if fail_kind == "service":
            level = "crit" if streak >= alert_after else "warn"
            return level, [f"连接被拒绝（连续 {streak} 次）"]
        return "unknown", [f"本机到目标不可达（连续 {streak} 次）"]

    zyb = _zyb(snap)
    if zyb.get("identity_invalid"):
        return "crit", ["token10 失效（identity_invalid=true）"]

    reasons: list[str] = []
    level = "ok"

    if not _is_healthy(snap):
        level = "crit" if streak >= alert_after else "warn"
        reasons.append(f"healthy=false（连续 {streak} 次）")

    if zyb.get("consecutive_fail", 0) > 0:
        level = max(level, "warn", key=LEVEL_ORDER.get)
        reasons.append(f"consecutive_fail={zyb['consecutive_fail']}")

    outcome = (zyb.get("last_search") or {}).get("outcome")
    if outcome in BAD_OUTCOMES:
        level = max(level, "warn", key=LEVEL_ORDER.get)
        reasons.append(f"last_search={outcome}")

    stats = zyb.get("stats") or {}
    prev_stats = _zyb(prev_snap).get("stats") or {}
    for key in ("degraded_final", "err_other"):
        cur, old = stats.get(key, 0), prev_stats.get(key)
        if old is not None and cur > old:
            level = max(level, "warn", key=LEVEL_ORDER.get)
            reasons.append(f"{key} +{cur - old}")

    return level, reasons


def decide_notify(
    prev_level: str,
    level: str,
    streak: int,
    notified_level: str,
    bad_seconds: int,
    cooldown_s: int,
    last_notified: int,
    now: int,
    unknown_after: int,
    min_bad_seconds: int,
    force: bool = False,
) -> tuple[bool, str | None]:
    """是否推送 + 从哪个档位恢复（恢复时用）。"""
    if force:
        return True, prev_level if level == "ok" and prev_level != "ok" else None

    if level == "ok":
        if prev_level == "ok":
            return False, None
        # 恢复：必须「确实推送过告警」且「异常持续够久」，避免闪断噪音
        if notified_level in ALERTED and bad_seconds >= min_bad_seconds:
            return True, prev_level
        return False, None

    if level == "unknown" and streak < unknown_after:
        return False, None
    if level != prev_level:
        return True, None
    return now - last_notified >= cooldown_s, None


def _fmt_duration(seconds: int) -> str:
    if seconds < 60:
        return f"{seconds} 秒"
    if seconds < 3600:
        return f"{seconds // 60} 分钟"
    return f"{seconds // 3600} 小时 {seconds % 3600 // 60} 分钟"


def render(
    level: str,
    snap: dict[str, Any] | None,
    reasons: list[str],
    streak: int,
    since: int | None,
    base_url: str,
    recovered_from: str | None = None,
    err: str = "",
) -> TaskResult:
    if recovered_from == "unknown":
        icon, title = "⚠️", "souti 探测已恢复（期间服务状态未知）"
    elif recovered_from:
        icon, title = "✅", "souti 已恢复"
    elif level == "ok":
        icon, title = "✅", "souti 正常"
    elif level == "unknown":
        icon, title = "⚠️", "souti 探测异常（本机网络）"
    else:
        icon = {"warn": "⚠️", "crit": "🚨"}[level]
        title = "souti 异常"

    head = f"<code>{esc(base_url)}</code>"
    if since:
        elapsed = max(0, int(time.time()) - since)
        if recovered_from or elapsed >= 60:
            label = "异常持续" if recovered_from else "已持续"
            head += f"  |  {label} {_fmt_duration(elapsed)}"

    if snap is None:
        body = f"{head}\n\n探测失败，连续 {streak} 次拿不到 /status。"
        if err:
            body += f"\n<pre>{esc(err[:300])}</pre>"
        body += (
            "\n👉 本机到目标不可达，先查本机网络/VPN/路由；"
            "服务是否受影响此时无法判断"
        )
        return TaskResult(title=f"{icon} {title}", body=body)

    zyb = _zyb(snap)
    last_search = zyb.get("last_search") or {}
    last_error = zyb.get("last_error") or {}
    identity = zyb.get("identity") or {}
    stats = zyb.get("stats") or {}
    count = last_search.get("count")

    lines = [
        head,
        "",
        f"健康      <b>{str(_is_healthy(snap)).lower()}</b>   连续失败  <b>{zyb.get('consecutive_fail', 0)}</b>",
        f"最近搜题  <b>{last_search.get('outcome') or '-'}</b>  ·  {last_search.get('latency_ms') or '-'}ms"
        f"  ·  count={count if count is not None else '-'}",
    ]
    if last_error and level != "ok":  # 成功后 last_error 不清空，正常态不展示避免误读
        lines.append(
            f"最近错误  errno={last_error.get('errno')}  {esc(str(last_error.get('errstr') or ''))}"
        )
    lines.append(
        f"身份      <code>{esc(str(identity.get('token10_masked') or '-'))}</code>"
        f"  vc={esc(str(identity.get('vc') or '-'))} ({esc(str(identity.get('vcname') or '-'))})"
        f"  source={esc(str(identity.get('source') or '-'))}"
    )
    lines.append(
        "累计      total {total} · ok {ok} · degraded_final {degraded_final}"
        " · err_identity {err_identity} · err_other {err_other}".format(
            total=stats.get("total", 0),
            ok=stats.get("ok", 0),
            degraded_final=stats.get("degraded_final", 0),
            err_identity=stats.get("err_identity", 0),
            err_other=stats.get("err_other", 0),
        )
    )

    if reasons:
        lines += ["", "👉 " + "；".join(esc(r) for r in reasons)]
    if recovered_from == "unknown":
        lines += ["", "<i>异常期间本机网络不通，告警可能未送达，请核对服务日志</i>"]
    hint = last_error.get("hint")
    if hint and level != "ok":
        lines.append(f"<i>{esc(str(hint))}</i>")

    return TaskResult(title=f"{icon} {title}", body="\n".join(lines))


@task("souti_watch")
async def souti_watch(ctx: TaskContext) -> TaskResult | None:
    opts = ctx.options
    base_url = str(opts.get("base_url") or "").strip()
    if not base_url:
        raise ValueError("souti_watch 缺少 options.base_url")

    alert_after = int(opts.get("alert_after_fails", 3))
    unknown_after = int(opts.get("unknown_after_fails", 2))
    min_bad = int(opts.get("min_bad_seconds", 180))
    cooldown_s = int(opts.get("cooldown_seconds", 60))
    force = bool(opts.get("always_notify", False))
    timeout = float(opts.get("timeout_s", 5))

    state = ctx.store.get_state(STATE_KEY) or {}
    prev_level = str(state.get("level") or "ok")
    prev_streak = int(state.get("streak") or 0)
    prev_snap = state.get("snapshot")
    prev_since = state.get("since")
    notified_at = int(state.get("notified_at") or 0)
    notified_level = str(state.get("notified_level") or "")

    snap: dict[str, Any] | None = None
    err, kind = "", "network"
    try:
        snap = await fetch_status(base_url, timeout)
    except Exception as e:  # noqa: BLE001 - 探测失败本身就是一种状态
        err = f"{type(e).__name__}: {e}"
        kind = classify_error(e)
        ctx.logger.warning("souti 探测失败(%s): %s", kind, err)

    streak = 0 if _is_healthy(snap) else prev_streak + 1
    level, reasons = evaluate(snap, prev_snap, streak, alert_after, kind)

    now = int(time.time())
    bad_seconds = now - int(prev_since) if prev_since else 0
    notify, recovered_from = decide_notify(
        prev_level=prev_level,
        level=level,
        streak=streak,
        notified_level=notified_level,
        bad_seconds=bad_seconds,
        cooldown_s=cooldown_s,
        last_notified=notified_at,
        now=now,
        unknown_after=unknown_after,
        min_bad_seconds=min_bad,
        force=force,
    )

    if level == "ok":
        since = None
    elif prev_level == "ok" or not prev_since:
        since = now
    else:
        since = prev_since

    if not ctx.dry_run:  # dry run 不污染状态，避免掩盖真实告警
        ctx.store.set_state(
            STATE_KEY,
            {
                "level": level,
                "streak": streak,
                "since": since,
                # notified_* 只在「真的送达」后由 on_delivered 更新，
                # 送达失败则保持原值 -> 下一轮会重试推送
                "notified_at": notified_at,
                "notified_level": notified_level,
                "snapshot": snap if snap is not None else prev_snap,
                "last_err": err or state.get("last_err") or "",
            },
        )

    if not notify:
        ctx.logger.info("souti 档位 %s（静默）", level)
        return None

    ctx.logger.info(
        "souti 档位 %s → 推送（%s）",
        level,
        "；".join(reasons) or f"恢复自 {recovered_from}",
    )
    result = render(
        level,
        snap,
        reasons,
        streak,
        prev_since if recovered_from else since,
        base_url,
        recovered_from,
        err,
    )
    result.on_delivered = lambda _msg_id: _mark_delivered(ctx, level, now)
    return result


def _mark_delivered(ctx: TaskContext, level: str, now: int) -> None:
    """消息确认送达后才记 notified_*；未送达则下轮继续重试。"""
    st = ctx.store.get_state(STATE_KEY) or {}
    st["notified_at"] = now
    st["notified_level"] = level
    ctx.store.set_state(STATE_KEY, st)
