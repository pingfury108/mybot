from __future__ import annotations

import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path

_FMT = "%(asctime)s %(levelname)-7s %(name)s | %(message)s"


def setup_logging(level: str = "INFO", log_file: str = "data/mybot.log") -> None:
    handlers: list[logging.Handler] = [logging.StreamHandler()]
    path = Path(log_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    handlers.append(RotatingFileHandler(path, maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8"))

    logging.basicConfig(level=level.upper(), format=_FMT, handlers=handlers, force=True)
    logging.getLogger("aiogram.event").setLevel(logging.WARNING)
    logging.getLogger("apscheduler.executors.default").setLevel(logging.WARNING)
