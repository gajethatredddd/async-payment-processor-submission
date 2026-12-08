"""Проверка статического ключа API без сравнения с ранним выходом."""

from secrets import compare_digest


def matches_api_key(candidate: str | None, expected: str) -> bool:
    """Проверяет предъявленный ключ побайтово.

    Args:
        candidate: Значение заголовка или None.
        expected: Настроенный секрет.

    Returns:
        Признак совпадения непустого ключа с секретом.
    """
    return candidate is not None and compare_digest(candidate.encode(), expected.encode())
