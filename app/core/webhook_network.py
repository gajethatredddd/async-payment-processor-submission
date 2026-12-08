"""Общие правила адресации webhook на границах API и HTTP-клиента."""

from ipaddress import IPv4Address, IPv4Network, IPv6Address, IPv6Network

PUBLIC_IPV6_UNICAST = IPv6Network("2000::/3")
IPV4_PROTOCOL_ASSIGNMENTS = IPv4Network("192.0.0.0/24")


def is_public_webhook_address(address: IPv4Address | IPv6Address) -> bool:
    """Проверяет, допустимо ли прямое соединение с адресом через публичный Интернет.

    Args:
        address: Литерал из URL или отдельный ответ DNS.

    Returns:
        Признак публичного одноадресного назначения без туннельных и зональных адресов.
    """
    if not address.is_global or address.is_multicast or address.is_reserved:
        return False
    if isinstance(address, IPv4Address):
        return address not in IPV4_PROTOCOL_ASSIGNMENTS
    return (
        address in PUBLIC_IPV6_UNICAST
        and address.scope_id is None
        and address.sixtofour is None
        and address.teredo is None
    )
