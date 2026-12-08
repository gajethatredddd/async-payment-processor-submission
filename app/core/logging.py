"""Общий текстовый формат журналов приложения."""

import logging


def configure_logging(level: str) -> None:
    """Настраивает уровень и формат сообщений процесса.

    Args:
        level: Проверенное имя уровня логирования.
    """
    logging.basicConfig(level=level, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    for name in ("aio_pika", "aiormq", "httpcore", "httpx"):
        logging.getLogger(name).setLevel(logging.WARNING)
