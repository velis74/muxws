"""One JSON line per finished stream on the `app.muxws.exchanges` logger, built on `peer.on_exchange`."""

import json
import logging

from collections.abc import Callable
from typing import Any

from muxws import Exchange, Peer

exchanges_logger = logging.getLogger("app.muxws.exchanges")

#: Longest payload written, in UTF-8 bytes of its JSON text; a longer one is written trimmed, as a string.
TRIM_PAYLOAD_SIZE = 4096

#: What a redacted value is written as.
MASK = "***"


def without_password(payload: Any, _side: str) -> None:
    """Mask the `password` key of a payload in place; `as_dict` calls it with a copy, before trimming."""
    if isinstance(payload, dict) and "password" in payload:
        payload["password"] = MASK


def without_cookie(record: dict[str, Any]) -> dict[str, Any]:
    """Mask the `cookie` header on both sides of `record`."""
    for side in (record["request"], record["response"]):
        if side["headers"] and "cookie" in side["headers"]:
            side["headers"]["cookie"] = MASK
    return record


def log_exchanges(
    peer: Peer,
    redact_payload: Callable[[Any, str], Any] | None = without_password,
    redact: Callable[[dict[str, Any]], dict[str, Any]] | None = without_cookie,
) -> Callable[[Exchange], None]:
    """Write every finished stream of `peer` to `app.muxws.exchanges` at `INFO`, redacted first."""

    def write(exchange: Exchange) -> None:
        record = exchange.as_dict(trim_payload_size=TRIM_PAYLOAD_SIZE, payload=redact_payload)
        if redact is not None:
            record = redact(record)
        exchanges_logger.info(json.dumps(record, separators=(",", ":")))

    return peer.on_exchange(write)
