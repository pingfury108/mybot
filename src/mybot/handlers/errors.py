from __future__ import annotations

import logging

from aiogram import Router
from aiogram.types import ErrorEvent

log = logging.getLogger(__name__)

router = Router(name="errors")


@router.errors()
async def on_error(event: ErrorEvent) -> bool:
    log.exception("handler 异常: %s", event.exception, exc_info=event.exception)
    upd = event.update
    msg = getattr(upd, "message", None) or getattr(upd, "callback_query", None)
    if msg is not None:
        try:
            await msg.answer("⚠️ 内部错误，已记录日志")
        except Exception:  # noqa: BLE001
            pass
    return True
