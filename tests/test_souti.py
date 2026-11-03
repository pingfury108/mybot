from __future__ import annotations

import errno

import aiohttp
import pytest

from mybot.tasks.souti_watch import classify_error, decide_notify, evaluate, render

HEALTHY = {
    "healthy": True,
    "providers": {
        "zyb": {
            "healthy": True,
            "consecutive_fail": 0,
            "identity_invalid": False,
            "last_search": {"outcome": "ok", "count": 1, "latency_ms": 300},
            "stats": {"total": 2, "ok": 2, "degraded_final": 0, "err_other": 0},
        }
    },
}


def _with(**zyb_over) -> dict:
    snap = {"healthy": True, "providers": {"zyb": dict(HEALTHY["providers"]["zyb"])}}
    snap["providers"]["zyb"].update(zyb_over)
    return snap


# ── 档位判定 ──


def test_healthy_is_ok() -> None:
    assert evaluate(HEALTHY, None, 0, 3) == ("ok", [])


def test_identity_invalid_is_crit() -> None:
    assert evaluate(_with(identity_invalid=True), None, 0, 3)[0] == "crit"


def test_unhealthy_below_threshold_is_warn() -> None:
    snap = _with(healthy=False)
    snap["healthy"] = False
    assert evaluate(snap, None, 2, 3)[0] == "warn"
    assert evaluate(snap, None, 3, 3)[0] == "crit"


def test_network_failure_is_unknown_not_crit() -> None:
    level, _ = evaluate(None, None, 5, 3, fail_kind="network")
    assert level == "unknown"


def test_service_failure_escalates() -> None:
    assert evaluate(None, None, 2, 3, fail_kind="service")[0] == "warn"
    assert evaluate(None, None, 3, 3, fail_kind="service")[0] == "crit"


def test_consecutive_fail_and_outcome_are_warn() -> None:
    assert evaluate(_with(consecutive_fail=1), None, 0, 3)[0] == "warn"
    assert evaluate(_with(last_search={"outcome": "degraded"}), None, 0, 3)[0] == "warn"


def test_stats_growth_is_warn() -> None:
    prev = _with(stats={"total": 2, "ok": 2, "degraded_final": 0, "err_other": 0})
    cur = _with(stats={"total": 3, "ok": 2, "degraded_final": 1, "err_other": 0})
    level, reasons = evaluate(cur, prev, 0, 3)
    assert level == "warn"
    assert any("degraded_final +1" in r for r in reasons)


# ── 异常分类 ──


def _conn_error(err: int) -> aiohttp.ClientConnectorError:
    return aiohttp.ClientConnectorError(None, OSError(err, "boom"))


def test_classify_refused_is_service() -> None:
    assert classify_error(_conn_error(errno.ECONNREFUSED)) == "service"


@pytest.mark.parametrize("code", [errno.EHOSTUNREACH, errno.ENETUNREACH, errno.ETIMEDOUT])
def test_classify_unreachable_is_network(code: int) -> None:
    assert classify_error(_conn_error(code)) == "network"


def test_classify_timeout_is_network() -> None:
    assert classify_error(TimeoutError()) == "network"


# ── 推送决策 ──

BASE = dict(
    prev_level="ok",
    level="ok",
    streak=0,
    notified_level="",
    bad_seconds=0,
    cooldown_s=60,
    last_notified=0,
    now=1000,
    unknown_after=2,
    min_bad_seconds=180,
)


def _d(**kw) -> tuple[bool, str | None]:
    return decide_notify(**{**BASE, **kw})


def test_ok_to_ok_silent() -> None:
    assert _d() == (False, None)


def test_ok_to_crit_pushes() -> None:
    assert _d(level="crit", streak=3) == (True, None)


def test_unknown_needs_two_rounds() -> None:
    assert _d(level="unknown", streak=1)[0] is False
    assert _d(level="unknown", streak=2)[0] is True


def test_flapping_recovery_suppressed() -> None:
    """没推送过告警 + 异常太短 → 不推恢复。"""
    assert _d(prev_level="crit", level="ok", notified_level="", bad_seconds=30) == (False, None)


def test_recovery_after_alert_pushes() -> None:
    ok, from_ = _d(prev_level="crit", level="ok", notified_level="crit", bad_seconds=300)
    assert (ok, from_) == (True, "crit")


def test_recovery_from_unknown_after_alert() -> None:
    ok, from_ = _d(prev_level="unknown", level="ok", notified_level="unknown", bad_seconds=300)
    assert (ok, from_) == (True, "unknown")


def test_cooldown_repeat() -> None:
    assert _d(prev_level="crit", level="crit", last_notified=990, now=1000)[0] is False
    assert _d(prev_level="crit", level="crit", last_notified=100, now=1000)[0] is True


def test_force_always_pushes() -> None:
    assert _d(force=True)[0] is True


# ── 渲染 ──


def test_render_recovery_from_unknown_warns() -> None:
    res = render("ok", HEALTHY, [], 0, 900, "http://x", recovered_from="unknown")
    assert "探测已恢复" in res.title
    assert "告警可能未送达" in res.body


def test_render_ok_is_normal_not_recovered() -> None:
    assert "正常" in render("ok", HEALTHY, [], 0, None, "http://x").title


def test_render_network_failure_hides_service_judgement() -> None:
    res = render("unknown", None, ["不可达"], 2, 900, "http://x", err="OSError: no route")
    assert "本机网络" in res.title
    assert "无法判断" in res.body
