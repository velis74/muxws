"""The msgpack codec, a binary implementation of `Codec` (WSM-CDC-006/007/008).

The module name carries a trailing underscore for the same reason `json_.py` does: a top-level
`msgpack.py` inside the package would shadow the third-party module this file imports.

`msgpack` is an optional extra (WSM-PKG-002). No other muxws module imports this one, so `msgpack`
is imported only by an application that imports this module. The module does not register itself
(WSM-CDC-014); the application calls `register_codec("msgpack", MsgpackCodec())` during bootstrap
(WSM-CDC-013).
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any, Final

import msgpack

from muxws.errors import ProtocolError, UndecodableValue
from muxws.frames import ABSENT, Frame, from_mapping, to_mapping

#: `use_bin_type=True` keeps `bytes` and `str` distinct on the wire; bytes are a payload type under
#: a binary codec (WSM-CDC-008). It is the msgpack 1.x default and is stated explicitly: with the
#: two types merged, round-trips within one language still succeed but the other port decodes
#: bytes as strings. `datetime=True` packs a timezone-aware `datetime` as the timestamp extension,
#: which TypeScript decodes as a `Date` (WSM-CDC-031).
_PACK_KWARGS: Final[dict[str, Any]] = {"use_bin_type": True, "datetime": True}

#: `str` decodes as `str` (envelope keys must be `str`), integer map keys are accepted as in
#: `@msgpack/msgpack`, and arrays decode as lists so that a round-trip is equal (WSM-CDC-006).
#: `timestamp=3` decodes the timestamp extension as a `datetime` in UTC (WSM-CDC-031).
_UNPACK_KWARGS: Final[dict[str, Any]] = {"raw": False, "strict_map_key": False, "use_list": True, "timestamp": 3}


def _unpack(data: str | bytes, what: str) -> Any:
    """Decode one msgpack value, turning every library failure into a `ProtocolError`.

    A correct peer never sends a text message under a binary codec, because it picks `send_bytes`
    from the declared `binary` (WSM-CDC-002). A `str` arriving here means the remote sent a text
    message on a binary connection; the original bytes cannot be recovered from it, so it raises
    `ProtocolError` (WSM-FRM-005).
    """
    if isinstance(data, str):
        raise ProtocolError(
            f"the msgpack codec was handed a text {what}: msgpack is a binary codec and a text "
            f"WebSocket message cannot carry it (WSM-CDC-002, WSM-FRM-005)"
        )
    try:
        return msgpack.unpackb(data, **_UNPACK_KWARGS)
    except OverflowError as exc:
        # A timestamp outside the years 1 to 9999 has no `datetime` (WSM-CDC-031).
        raise ProtocolError(f"the msgpack codec could not decode the {what}: {exc} (WSM-CDC-031)") from exc
    except (msgpack.UnpackException, ValueError, TypeError) as exc:
        raise ProtocolError(f"the msgpack codec could not decode the {what}: {exc} (WSM-FRM-005)") from exc


class MsgpackCodec:
    """`Codec` implementation over the `msgpack` package."""

    name = "msgpack"
    #: Declared, not inferred (WSM-CDC-002). The peer reads this to choose `send_bytes`, not the type
    #: `encode` returned.
    binary = True

    def encode(self, frame: Frame) -> bytes:
        return msgpack.packb(to_mapping(frame), **_PACK_KWARGS)

    def decode(self, message: str | bytes) -> Frame:
        try:
            mapping = _unpack(message, "message")
        except ProtocolError as exc:
            if not isinstance(exc.__cause__, OverflowError):
                raise
            raise _undecodable_timestamp(message, exc) from exc.__cause__
        if not isinstance(mapping, dict):
            raise ProtocolError(f"a frame must decode to a map, got {type(mapping).__name__} (WSM-FRM-005)")
        return from_mapping(mapping)

    def encode_payload(self, payload: Any) -> bytes:
        return msgpack.packb(payload, **_PACK_KWARGS)

    def decode_payload(self, data: str | bytes) -> Any:
        return _unpack(data, "reassembled payload")


def _undecodable_timestamp(message: str | bytes, error: ProtocolError) -> ProtocolError:
    """`UndecodableValue` with the envelope of a message holding a timestamp without a `datetime`.

    The message is decoded again with the extension as `msgpack.Timestamp`, which has no range limit,
    so the peer can reset the stream it names (WSM-CDC-031). A message that does not decode to a frame
    that way raises `error`.
    """
    try:
        mapping = msgpack.unpackb(message, **{**_UNPACK_KWARGS, "timestamp": 0})
        if not isinstance(mapping, dict):
            return error
        frame = from_mapping(mapping)
    except (msgpack.UnpackException, ValueError, TypeError, ProtocolError):
        return error
    envelope = replace(frame, payload=ABSENT, headers=None, trailers=None)
    return UndecodableValue(str(error), envelope)
