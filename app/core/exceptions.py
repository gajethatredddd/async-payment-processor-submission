"""Прикладные ошибки с безопасными сообщениями для клиента и журналов."""


class PaymentNotFoundError(Exception):
    """Платёж с запрошенным идентификатором отсутствует."""


class IdempotencyConflictError(Exception):
    """Ключ идемпотентности уже связан с другим содержимым запроса."""


class RetryableProcessingError(Exception):
    """Временный отказ при обработке платежа или доставке уведомления."""


class PermanentProcessingError(Exception):
    """Отказ, после которого дальнейшие попытки лишены смысла."""


class PaymentBusyError(Exception):
    """Доставка должна подождать освобождения временного владения."""


class ProcessingFailure(Exception):
    """Зафиксированный итог попытки, по которому consumer выбирает маршрут."""

    def __init__(self, attempt: int, reason: str, *, terminal: bool) -> None:
        """Сохраняет данные неудачной попытки без исходного исключения.

        Args:
            attempt: Номер фактически завершившейся попытки.
            reason: Безопасное описание для DLQ.
            terminal: Признак постоянной ошибки или исчерпанных попыток.
        """
        super().__init__(reason)
        self.attempt = attempt
        self.terminal = terminal
