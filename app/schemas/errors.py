"""Схемы ошибок, возвращаемых HTTP API."""

from pydantic import BaseModel, Field


class ErrorResponse(BaseModel):
    """Ответ с безопасным описанием причины отказа."""

    detail: str = Field(description="Описание ошибки")


class InvalidRequestResponse(ErrorResponse):
    """Ответ о некорректных данных с путями ошибочных полей."""

    fields: list[list[str | int]] = Field(description="Пути ошибочных полей запроса")
