from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import Awaitable, Callable
from typing import Any

from aiogram import Bot
from aiogram.exceptions import TelegramNetworkError, TelegramRetryAfter
from aiogram.types import BufferedInputFile, LinkPreviewOptions, Message

log = logging.getLogger(__name__)

LIMIT = 4000  # 单条上限 4096，留余量
MAX_PARTS = 3  # 片段超过这个数就改发文件
MAX_RETRY = 3
_TAG_RE = re.compile(r"<[^>]+>")


def esc(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def html_to_text(html: str) -> str:
    return _TAG_RE.sub("", html)


def split_text(text: str, limit: int = LIMIT) -> list[str]:
    text = text.strip()
    if len(text) <= limit:
        return [text]

    parts: list[str] = []
    buf = ""
    for block in text.split("\n\n"):
        while len(block) > limit:  # 单个超长块硬切
            cut = block.rfind("\n", 0, limit)
            if cut <= 0:
                cut = limit
            if buf:
                parts.append(buf)
                buf = ""
            parts.append(block[:cut])
            block = block[cut:].lstrip("\n")
        candidate = f"{buf}\n\n{block}" if buf else block
        if len(candidate) <= limit:
            buf = candidate
        else:
            parts.append(buf)
            buf = block
    if buf:
        parts.append(buf)
    return parts


class Notifier:
    def __init__(self, bot: Bot, default_chat_id: int) -> None:
        self._bot = bot
        self._default_chat_id = default_chat_id

    async def send(
        self,
        text: str,
        chat_id: int | None = None,
        thread_id: int | None = None,
        filename: str = "report.md",
        timeout: float = 20.0,
    ) -> int | None:
        """发送文本，自动分片；片段过多时改发文件。返回最后一条消息 id。"""
        async with asyncio.timeout(timeout):  # 兜住网络卡死，避免拖住整个调度
            return await self._send(text, chat_id, thread_id, filename)

    async def _send(
        self,
        text: str,
        chat_id: int | None,
        thread_id: int | None,
        filename: str,
    ) -> int | None:
        target = chat_id if chat_id is not None else self._default_chat_id
        parts = split_text(text)

        if len(parts) > MAX_PARTS:
            doc = BufferedInputFile(html_to_text(text).encode("utf-8"), filename=filename)
            msg = await self._retry(lambda: self._bot.send_document(chat_id=target, document=doc, **self._extra(thread_id)))
            return msg.message_id if msg else None

        last_id: int | None = None
        for i, part in enumerate(parts, 1):
            body = part if len(parts) == 1 else f"{part}\n\n<i>({i}/{len(parts)})</i>"
            msg = await self._retry(lambda b=body: self._bot.send_message(chat_id=target, text=b, **self._extra(thread_id)))
            if msg:
                last_id = msg.message_id
        return last_id

    @staticmethod
    def _extra(thread_id: int | None) -> dict[str, Any]:
        extra: dict[str, Any] = {"link_preview_options": LinkPreviewOptions(is_disabled=True)}
        if thread_id is not None:
            extra["message_thread_id"] = thread_id
        return extra

    async def _retry(self, call: Callable[[], Awaitable[Message]]) -> Message | None:
        for attempt in range(MAX_RETRY):
            try:
                return await call()
            except TelegramRetryAfter as e:
                log.warning("触发限流，%ss 后重试", e.retry_after)
                await asyncio.sleep(e.retry_after)
            except TelegramNetworkError as e:
                if attempt == MAX_RETRY - 1:
                    raise
                wait = 2**attempt
                log.warning("网络错误(%s)，%ss 后重试", e, wait)
                await asyncio.sleep(wait)
        return None
