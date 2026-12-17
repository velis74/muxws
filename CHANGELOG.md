# Changelog

All notable changes to `muxws` will be documented in this file. One version number covers the Python package and
the npm package; the wire subprotocol is versioned separately (`muxws.v1.<codec>`) and is unchanged by every release
below.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.4.10] - 2026-12-17

### Added

- `Exchange.as_dict(trim_payload_size=None, *, payload=None)` (TypeScript `asDict({ trimPayloadSize, payload })`):
  `payload(value, side)` is called with a JSON-ready copy of each payload and its side (`"request"` or
  `"response"`) before trimming. Returning `None` (TypeScript `undefined` or `null`) keeps the copy, changed in
  place or not; any other return value, made JSON-ready, takes the payload's place in the record. A redaction hook
  receives the whole value of a payload the record holds trimmed (WSM-OBS-010). TypeScript exports
  `ExchangeSideName`.
- `ExchangeSide.bytes` (TypeScript `bytes`, optional in the `ExchangeSide` interface and always set on an
  `Exchange`'s sides), also `bytes` in each side of the `as_dict` record: the encoded size of the side's payloads
  under the peer's codec, fragments as sent, written by this peer (as the call that sent the payload encoded it)
  or received from the remote; frame envelopes, headers and trailers not counted. Both peers report the same
  number when they encode the payloads to the same length; Python and TypeScript can write a number differently
  (JSON `1.0` and `1`) (WSM-OBS-012).

### Changed

- An `on_exchange` handler is called once the stream has left the stream table and the frames this peer queued
  on it have been written or dropped, instead of when it left the stream table (WSM-OBS-004).
- The exchange log recipe (`docs/examples/exchange_logging.py`, `exchange-logging.ts`) redacts payloads in place
  through the `payload` hook.
- Python `MsgpackCodec` decodes the msgpack timestamp extension, also a TypeScript `Date`, as a `datetime` in UTC
  instead of `msgpack.Timestamp` (WSM-CDC-031). Migration: a receiver that calls `.to_datetime()` on such a value
  uses the value itself.

### Fixed

- An exchange whose stream closed without a reset but whose frames the connection ended before writing, such as a
  `notify()` whose `open` was still queued, has the outcome `"lost"` instead of `"ok"` (WSM-OBS-006).
- `as_dict()` / `asDict()` copies an array, object, dict or list that holds itself (a child with a pointer to its
  parent) with the string `"[Circular]"` in place of the repeated container, instead of recursing without end.
- Python `as_dict()` returns a JSON-ready record also for a payload or a `payload` hook result holding a `set`,
  `frozenset`, `datetime`, `date`, `time`, `Enum` member or another object, as TypeScript does (WSM-OBS-010).
- TypeScript `asDict()` copies a `Date`, a class instance or another non-plain object in a payload, header or
  trailer as `JSON.stringify` writes it, instead of holding it by reference, so the record is JSON-ready and a
  change to it does not reach the application's object.
- TypeScript `MsgpackCodec` encodes a `Map` in a payload or in headers as a msgpack map with every entry, string
  and number keys keeping their type (a Python peer decodes `new Map([[1, "a"]])` as `{1: "a"}`); it was encoded as
  an empty map. A `Set`, and a `Map` key that is not a string or a number, throw `TypeError` instead of encoding as
  an empty map. Nesting through a `Map` counts towards the encoder's limit of 100 levels (WSM-CDC-030).
- `open()`, `request()`, `notify()`, `send()`, `send_headers()`, `end()` and `reply()` encode their frame when they
  are called. They raise the codec's error for a payload, headers or trailers the codec cannot encode, and
  `ProtocolError` for headers or trailers that do not fit in one frame (WSM-FRG-020/021); nothing is sent, no stream
  id is allocated, no header state changes, and the stream can still send. The writer reset the stream with
  `INTERNAL_ERROR` for such a frame, or closed the connection with 1011 when the stream was already closed, and the
  caller got no error. On the first frame of an answer the reply headers interceptors run before the frame is
  encoded and the frame carries the headers they leave; after a codec error they have run. A change to the payload,
  headers or trailers after the call no longer changes what is sent. The reset of a raising handler is sent without
  an error payload that cannot be sent, instead of closing the connection (WSM-ERR-017).
- TypeScript `MsgpackCodec` decodes the msgpack timestamp extension as a `Date`; it was decoded as an empty object.
  Python `MsgpackCodec` encodes a timezone-aware `datetime` as the timestamp extension (it raised `TypeError`), so a
  `Date` and a `datetime` cross between the ports. A naive `datetime` raises `ValueError`, and an invalid TypeScript
  `Date` throws `TypeError` instead of encoding as 1970-01-01. A timestamp outside the years 1 to 9999 resets its
  stream with `PROTOCOL_ERROR` in Python instead of closing the connection with 1011 (WSM-CDC-031).
- A frame's payload is encoded once, by the call that sends it: the writer sends that encoding, or slices a frame
  over the cap from the payload's bytes inside it, instead of encoding the payload again. A queued frame keeps its
  encoding and not the payload object, unless an `on_frame` handler was registered before the call.

## [0.4.9] - 2026-12-02

### Fixed

- The npm package is published from GitHub Actions. Version 0.4.8 is on PyPI only.

## [0.4.8] - 2026-12-02

### Changed

- Both packages are published from GitHub Actions through trusted publishing. The npm package carries a provenance
  statement and the PyPI files carry PEP 740 attestations, both linking the package to this repository's workflow
  run and commit.

## [0.4.6] - 2026-11-20

### Added

- `peer.on_exchange(handler, *, max_payloads=100)` (TypeScript `peer.onExchange(handler, { maxPayloads })`): the
  handler is called once per finished stream, on every close path, with an `Exchange` (WSM-OBS-004 to WSM-OBS-011).
  Payloads are the logical values, reassembled and decoded; `max_payloads` limits how many per side the handler
  receives. A peer with no handler registered records nothing.
- `Exchange` and `ExchangeSide` (Python and TypeScript): what each side sent (headers, payloads, payload count,
  trailers, end), the outcome (`ok`, `reset`, `lost`) with the reset's origin, code and reason, the start time,
  the time to the first response and the duration. `Exchange.as_dict(trim_payload_size=None)` (TypeScript
  `asDict({ trimPayloadSize })`) returns the same JSON-ready record in both languages, binary values as base64
  and long payloads trimmed by the length of the JSON text `JSON.stringify` writes (Python writes numbers, key order
  and lone surrogates the same way). TypeScript also exports `ExchangeOutcome`, `ExchangeParty`, `ExchangeOptions`,
  `ExchangeDictOptions`, `ExchangeDict` and `ExchangeSideDict`.

### Fixed

- An `async for` over a stream the remote opened with `end` (`request()`, `notify()`, or a fragmented `open` whose
  last fragment carries `end`) ends at once instead of waiting forever (WSM-API-030).

## [0.4.5] - 2026-11-17

### Changed

- The Python package is built with `uv_build`. The `dev` and `demo` extras are gone: development and demo
  dependencies are the `dev` dependency group (`uv sync`).

### Fixed

- The icon in the README resolves on the PyPI project page.

## [0.4.4] - 2026-10-27

### Added

- `oneway`, an optional boolean field of the `open` frame (WSM-FRM-020). The receiver of a `oneway` stream
  sends no frame on it (WSM-STM-040): no implicit end when the handler returns, no reset when the handler
  raises (the error is logged), and no reset when the open is refused for a missing handler, a sent `goaway`
  or the concurrency limit (the open is dropped and logged). The handler runs with the stream
  `half_closed_remote`; every send on it raises `StreamClosed`, and `reset()` closes it without a frame.
- `Frame.oneway` (Python and TypeScript).

### Changed

- `notify()` sends its `open` with `end` and `oneway` and closes the stream when the `open` is enqueued
  (WSM-API-005, WSM-STM-041): a push takes one frame and the remote answers nothing. A remote that does
  not implement `oneway` answers as for `open(end)`; the answer names a closed stream and is ignored.
  The wire subprotocol stays `muxws.v1.<codec>`: a receiver ignores fields it does not know (WSM-FRM-001).

## [0.4.3] - 2026-10-19

### Added

- `SameOrigin` (Python and TypeScript), an `allowed_origins` / `allowedOrigins` policy that allows an `Origin`
  with the host and port of the handshake's `Host` header, plus the origins listed in `also`. With
  `trust_forwarded_host` / `trustForwardedHost`, the first entry of `X-Forwarded-Host` takes the place of `Host`
  when present.
- `parse_origin` (Python) and `parseOrigin` (TypeScript) are public, exported from the package root.
- `Peer.is_closed` (Python) / `Peer.isClosed` (TypeScript): true once the peer has reported its
  `will_retry: false` close, false while it is open and while a dialer's reconnect helper is between sockets
  (WSM-RCN-046).
- An `on_close` / `onClose` handler registered on a closed peer is called before the registration returns, with
  the `will_retry: false` close the peer reported (WSM-RCN-047).

### Fixed

- `close()` called while a dialer's reconnect helper is between sockets reports the `will_retry: false` close
  (code 1000), in both ports. It stopped the helper but reported nothing, so `on_close` never told the
  application that no reconnection follows.
- A peer reports at most one `will_retry: false` close for its lifetime, as WSM-RCN-040 states; adopting a new
  socket no longer re-arms the report.
- TypeScript: the type declarations resolve under every `moduleResolution`. `exports` carries a `types` condition
  per entry point and format (`.d.ts` for `import`, `.d.cts` for `require`), relative imports in the declarations
  name their file as `node16` / `nodenext` require, and `typesVersions` maps `muxws/node` and `muxws/msgpack` for
  `node10`. Previously only `bundler` resolution found the types.

## [0.4.2] - 2026-10-18

### Added

- `accept()` checks the handshake's `Origin` header when given `allowed_origins` (Python) /
  `allowedOrigins` (TypeScript): an iterable of exact origins (scheme and host compared case-insensitively,
  default ports filled in) or a function of the header value. With a list, a request without `Origin` is
  refused. A refused Starlette socket is answered with HTTP 403; a `websockets` or `ws` connection is closed
  with 1008. `accept()` raises the new `OriginRefused`, and `serve()` returns. The default checks nothing.
- TypeScript: `AcceptOptions.request`, the upgrade request `ws` emits with the connection, from which
  `accept()` reads `Origin`.

## [0.4.1] - 2026-10-16

### Fixed

- `Peer.close()` and a connection-level protocol error send every queued frame, including every remaining fragment
  of a fragmented payload, before closing the socket, bounded by the drain deadline. The socket was previously
  closed after a fixed number of event-loop turns, which could truncate a large reply or lose `goaway` (Python and
  TypeScript).
- TypeScript: the outbound frame accounting no longer goes negative after a fragmented send, which let `close()`
  close the socket before `goaway` was sent.
- Python: an exception from the socket adapter's `close()` during `Peer.close()` or a connection failure is logged
  as a warning and the peer is still marked closed, failing its live streams and calling `on_close`, as in
  TypeScript.
- After a connection-level protocol error or a read-loop failure, `open()` raises `ConnectionGoingAway` while the
  queued frames are being sent, and `close()` does not send a second `goaway` (WSM-CON-021; Python and TypeScript).
- An `open` larger than the frame cap has its id checked for parity and monotonicity and recorded as the remote's
  highest open before the `PAYLOAD_TOO_LARGE` reset. A later `data` or `reset` on that id is ignored instead of
  ending the connection, and an over-cap `open` with a wrong-parity or non-increasing id ends the connection with
  `goaway(PROTOCOL_ERROR)` (Python and TypeScript).
- An over-cap `data` or `reset` naming an id that is not live is no longer answered with a `reset`. At or below the
  high-water mark it is ignored (WSM-STM-002), and above it the connection ends with `goaway(PROTOCOL_ERROR)`
  (WSM-STM-003) (Python and TypeScript).
- A peer whose read loop raises sends `goaway(INTERNAL_ERROR)`, reports close code 1011 and closes its socket.
  Previously it marked itself closed and left the WebSocket open. In Python this also covers exceptions raised
  outside frame dispatch, which used to escape `serve()` with `is_open` still true.
- A frame the writer cannot encode or send, when no live stream is left to fail, closes the socket with 1011
  instead of only marking the peer closed (Python and TypeScript).
- `from_mapping` / `fromMapping` reject envelope fields of the wrong type (for example a string `stream`, a
  non-boolean `end` or a non-string `type`) with `ProtocolError`, so such a message is a connection-level protocol
  error (`goaway(PROTOCOL_ERROR)`, close 1002) in both ports. A non-string `type` with frame logging at debug level
  previously stopped the Python read loop while the peer reported itself open, and closed the TypeScript
  connection with 1011.
- A reassembled payload the codec cannot decode, or fragments of one payload that mix text and binary values, reset
  only that stream with `PROTOCOL_ERROR`; the connection stays open (Python and TypeScript).
- The WebSocket close sent by `Peer.close()` or at the end of a connection-level protocol error carries at most 123
  UTF-8 bytes of reason, cut at a character boundary. A longer reason made `ws`, browser `WebSocket` and
  `websockets` reject the close and leave the socket open. The `goaway` frame and the close report still carry the
  full reason.
- Resetting or cancelling a stream drops the stream's queued frames that have not been sent, including the
  remaining fragments of a payload that is partly sent; the `reset` ends the fragment sequence on the receiver. A
  `reset` received from the remote drops this peer's queued frames for that stream in the same way. An `open` of
  which nothing has been sent yet is still sent before the `reset` (Python and TypeScript).
- A frame that fails to encode when the writer advances past the previous frame on its stream resets only that
  stream, with the codec's error as the reason, and drops the frames queued behind it, instead of sending them
  after the stream has failed (Python and TypeScript).
- An `open` whose payload the codec cannot encode fails its stream with `INTERNAL_ERROR` and sends nothing for the
  id. A `reset` for that id was sent before, and the remote, which had not seen the id, ended the connection
  (WSM-STM-003) (Python and TypeScript).
- `connect()` checks `max_frame_bytes` / `maxFrameBytes` and copies the hello before dialing, so an unusable frame
  cap or an uncopyable hello raises without opening a socket; any other failure after the dial and before the hello
  closes the dialled socket (Python and TypeScript).
- Python: `accept()` and `serve()` close a `websockets` connection whose negotiated subprotocol is not
  `muxws.v1.<codec>` with 1008 before raising `CodecMismatch`.
- TypeScript: `muxws/node` `accept()` and `connect()` log the negotiated-subprotocol error line on a codec mismatch
  detected on an open socket, as the browser `connect()` and Python do.
- The negotiated-subprotocol error line logged on an open-socket codec mismatch names the `VITE_MUXWS_CODEC` and
  `MUXWS_CODEC` environment variables (Python and TypeScript, WSM-CDC-029).
- `PeerRegistry` keeps one close handler per peer across reconnects; re-registering a peer after each reconnect no
  longer adds another handler to it (Python and TypeScript).
- Python: `Peer.ping()` removes its pending entry when the caller is cancelled, not only on a pong or a timeout.
- TypeScript: `muxws/node` opens a `ws+unix:` socket path as written in the URL, as Python does: a space or
  non-ASCII character in the path is no longer percent-encoded, `%XX` is not decoded, and a trailing space stays
  part of the path.
- Python: `MemorySocket.receive()` raises `ConnectionClosed` on every call after the socket closes, instead of
  waiting forever on the second call.
- TypeScript: `ConnectionClosed` with no message (or an empty one) takes its message from `reason`, then
  `"connection closed"`, as in Python.
- TypeScript: `Peer.onError` handlers are called in isolation: a handler that throws is logged and the remaining
  handlers still run, and a throwing handler on the handler-teardown path no longer produces an unhandled
  rejection.
- `Reconnect` rejects a NaN initial delay, factor or max delay at construction (`ValueError` in Python, `Error` in
  TypeScript).
- An unknown frame type is logged once per peer instead of once per frame, for at most 32 distinct types
  (WSM-FRM-002; Python and TypeScript).

## [0.4.0] - 2026-10-16

### Added

- Header interceptors on `Peer`, each registration returning its unregister function:
  - `peer.intercept_open(interceptor)` / `peer.interceptOpen(interceptor)`: a synchronous
    `(headers, payload)` callback that `open()`, `notify()` and `request()` run before a stream id is
    allocated. It mutates a copy of the caller's headers, and the result is what the `open` frame carries.
  - `peer.intercept_reply_headers(interceptor)` / `peer.interceptReplyHeaders(interceptor)`: a synchronous
    `(headers, stream)` callback run by the call that sends this peer's first frame on a stream the remote
    opened, including the implicit end of a handler that returns. It mutates a copy of that call's headers.
  - `peer.intercept_incoming_headers(interceptor)` / `peer.interceptIncomingHeaders(interceptor)`: a
    `(headers, stream)` callback that runs once per stream with the remote's leading headers, read-only.
- `connect()`, `accept()` and `serve()` take `open_interceptors`, `reply_headers_interceptors` and
  `incoming_headers_interceptors` (`openInterceptors`, `replyHeadersInterceptors`,
  `incomingHeadersInterceptors` in TypeScript) and register them before the peer sends or reads a frame.
- New exported types: `OpenInterceptor`, `ReplyHeadersInterceptor`, `IncomingHeadersInterceptor`.
- `ws+unix:///path/to.sock:/request-target` URLs dial a WebSocket over a Unix domain socket, in Python and from
  `muxws/node`. The URL is split on the first `:` of its path in both languages.
- `TransportUrlError` and `TransportUnsupportedError`, exported from the package root: the bases of every error a
  transport raises for an address it cannot open or a runtime that cannot provide it. Concrete classes live in
  their transport's module: Python `WebsocketUrlError`, `WebsocketsNotInstalledError`, `UnixUrlError`,
  `UnixSocketsUnsupportedError`; TypeScript `WsUrlError`, `WsNotInstalledError`, `UnixUrlError` (`muxws/node`) and
  `UnixSocketsUnsupportedError` (`muxws`).
- Python: `parse_unix_url` and `UnixTarget` in `muxws.transports.unix`; `require_websockets`, `verify_dialable_url`
  and `INSTALL_HINT` in `muxws.transports.websockets_`.

### Changed

- A malformed `ws:` / `wss:` URL raises `WebsocketUrlError` (Python) or `WsUrlError` (`muxws/node`) instead of the
  transport library's own exception, which is chained as the cause. A missing `websockets` / `ws` package raises
  `WebsocketsNotInstalledError` / `WsNotInstalledError`, naming the install command. See the migration guide.
- The `websockets` extra requires `websockets>=14`. With 12 and 13 the TCP dial failed with a `TypeError` from
  `create_connection`.
- Fragmentation slices the UTF-8 encoding of a payload on byte offsets. Fragment boundaries are unchanged; splitting
  a large payload is an order of magnitude faster in both ports.

### Fixed

- TypeScript: `peer.close()` or `stop()` while the reconnect helper was dialling or waiting for the hello no longer
  lets that attempt establish. A socket the dial returns afterwards is closed, `isOpen` stays false and
  `onReconnect` does not fire. Python: a `stop()` during the hello closes the socket of that attempt.
- Python: cancelling the task awaiting `peer.request(..., timeout=...)` sends `reset(CANCELLED)` and closes the
  stream, as it does without a timeout.
- Python: `backoff_delay()` and `unjittered_delay()` return the cap after about 1024 failed attempts instead of
  raising `OverflowError`, which stopped the reconnect helper.

## [0.3.1] - 2026-08-13

### Changed

- Build only: `vite.config.ts` resolves its entry points through `import.meta.dirname`. The library code is that of
  0.3.0.

## [0.3.0] - 2026-08-13

### Added

- Leading headers from the answering side. `stream.send_headers()` / `stream.sendHeaders()` sends them on a
  payload-less `data` frame, and `send()`, `end()` and `reply()` take `headers` for the same purpose. The opener
  reads them as `stream.reply_headers` / `stream.replyHeaders`; `reply_headers_arrived` / `replyHeadersArrived`
  settles once they can no longer change, including on a stream that ends without an answer.

### Changed

- Headers ride only the first stream-level frame a peer sends on a stream. Headers on a later frame reset that
  stream with `PROTOCOL_ERROR`; the connection stays open. A second `send_headers()` raises.
- TypeScript: the handshake refusals of `subprotocol.select` and `BrowserSocket.connect` are written through
  `logger`, so `logger.level` governs them.

## [0.2.0] - 2026-08-10

### Changed

- Package metadata only. The library code is that of 0.1.0.

## [0.1.0] - 2026-08-10

### Added

- First release: the Python package `muxws` and the npm package `muxws`, speaking the `muxws.v1` wire with the
  `json` and `msgpack` codecs.

[0.4.9]: https://github.com/velis74/muxws/compare/v0.4.8...v0.4.9
[0.4.8]: https://github.com/velis74/muxws/compare/v0.4.6...v0.4.8
[0.4.6]: https://github.com/velis74/muxws/compare/v0.4.5...v0.4.6
[0.4.5]: https://github.com/velis74/muxws/compare/v0.4.4...v0.4.5
[0.4.4]: https://github.com/velis74/muxws/compare/v0.4.3...v0.4.4
[0.4.3]: https://github.com/velis74/muxws/compare/v0.4.2...v0.4.3
[0.4.2]: https://github.com/velis74/muxws/compare/v0.4.1...v0.4.2
[0.4.1]: https://github.com/velis74/muxws/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/velis74/muxws/compare/v0.3.1...v0.4.0
[0.3.1]: https://github.com/velis74/muxws/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/velis74/muxws/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/velis74/muxws/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/velis74/muxws/releases/tag/v0.1.0
