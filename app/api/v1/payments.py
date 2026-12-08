"""Маршруты приёма и чтения платежей."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, Request
from slowapi import Limiter
from slowapi.util import get_remote_address

from app.api.dependencies import payment_service
from app.schemas.errors import ErrorResponse, InvalidRequestResponse
from app.schemas.payment import PaymentAccepted, PaymentCreate, PaymentDetails
from app.services.payment import PaymentService

limiter = Limiter(key_func=get_remote_address, storage_uri="memory://")

router = APIRouter(
    prefix="/payments",
    tags=["Платежи"],
    responses={
        401: {"model": ErrorResponse, "description": "Неверный ключ"},
        422: {"model": InvalidRequestResponse, "description": "Некорректные данные запроса"},
        500: {"model": ErrorResponse, "description": "Внутренняя ошибка сервиса"},
    },
)
Service = Annotated[PaymentService, Depends(payment_service)]
IdempotencyKey = Annotated[
    str,
    Header(
        alias="Idempotency-Key",
        min_length=1,
        max_length=128,
        pattern=r"^[!-~]+$",
        description="Ключ запроса длиной до 128 печатных символов ASCII без пробелов",
    ),
]


@router.post(
    "",
    status_code=202,
    summary="Принять платёж",
    responses={
        409: {"model": ErrorResponse, "description": "Конфликт ключа запроса"},
        413: {"model": ErrorResponse, "description": "Превышен размер запроса"},
        429: {"model": ErrorResponse, "description": "Превышен лимит запросов"},
    },
)
@limiter.limit("30/minute")
async def create_payment(
    request: Request, payment: PaymentCreate, key: IdempotencyKey, service: Service
) -> PaymentAccepted:
    """Принимает платёж на асинхронную обработку.

    Args:
        request: HTTP-запрос для определения IP клиента.
        payment: Данные платежа.
        key: Ключ идемпотентности.
        service: Сервис текущего запроса.

    Returns:
        Первоначальная квитанция о приёме запроса.
    """
    return await service.create(payment, key)


@router.get(
    "/{payment_id}",
    summary="Получить платёж",
    responses={404: {"model": ErrorResponse, "description": "Платёж отсутствует"}},
)
async def get_payment(payment_id: UUID, service: Service) -> PaymentDetails:
    """Возвращает актуальные сведения о платеже.

    Args:
        payment_id: Идентификатор платежа.
        service: Сервис текущего запроса.

    Returns:
        Публичные поля платежа и его текущий статус.
    """
    return await service.get(payment_id)
