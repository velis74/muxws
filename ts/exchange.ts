/**
 * `Exchange`: the record of one finished stream that `peer.onExchange` handlers receive.
 *
 * The same record as Python's `muxws.Exchange`. Payloads are the logical values (reassembled and decoded), never
 * fragments. Durations are milliseconds.
 */

import { ConnectionLost, type StreamReset } from './errors';

/** How a stream ended: both sides ended, a reset, or a lost socket. */
export type ExchangeOutcome = 'ok' | 'reset' | 'lost';

/** This peer or the remote. */
export type ExchangeParty = 'local' | 'remote';

/** What one side of a stream sent. */
export interface ExchangeSide {
  /** The side's leading headers; `null` when it sent none. */
  readonly headers: Record<string, unknown> | null;
  /** The side's payloads in order, cut to the handler's `maxPayloads`. */
  readonly payloads: readonly unknown[];
  /** How many payloads the side sent in total, including the ones not in `payloads`. */
  readonly payloadCount: number;
  /** The trailers of the side's end frame; `null` when it sent none. */
  readonly trailers: Record<string, unknown> | null;
  /** Whether the side sent `end`. */
  readonly ended: boolean;
  /**
   * Payload bytes of the side's frames on the wire: what this peer wrote, or what it received. Always set on an
   * `Exchange`'s sides; `Exchange`'s constructor takes 0 for a side without it.
   */
  readonly bytes?: number;
}

/** Which side of an exchange a payload belongs to. */
export type ExchangeSideName = 'request' | 'response';

/** `onExchange()`'s options object. */
export interface ExchangeOptions {
  /** How many payloads per side the handler receives; `null` for all. Defaults to 100. */
  maxPayloads?: number | null;
}

/** `asDict()`'s options object. */
export interface ExchangeDictOptions {
  /** The UTF-8 byte length above which a payload's JSON text is trimmed; `null` (default) for no trimming. */
  trimPayloadSize?: number | null;
  /**
   * Called with a JSON-ready copy of each payload and its side, before trimming. It may change the copy in place
   * and return `undefined` (or `null`), which keeps the copy, or return the value the record holds instead; that
   * value is made JSON-ready as the payload is.
   */
  payload?: ((value: unknown, side: ExchangeSideName) => unknown) | null;
}

/** One side of `asDict()`'s result. */
export type ExchangeSideDict = {
  headers: Record<string, unknown> | null;
  payloads: unknown[];
  payload_count: number;
  bytes: number;
  trailers: Record<string, unknown> | null;
  ended: boolean;
};

/**
 * `asDict()`'s result: the same keys, in the same order, as Python's `Exchange.as_dict()`.
 *
 * A type alias, not an interface, so it is assignable to `Record<string, unknown>`.
 */
export type ExchangeDict = {
  ts: string;
  conn: string;
  stream: number;
  opened_by: ExchangeParty;
  oneway: boolean;
  request: ExchangeSideDict;
  response: ExchangeSideDict;
  outcome: ExchangeOutcome;
  reset_by: ExchangeParty | null;
  code: number | null;
  reason: string | null;
  first_response_ms: number | null;
  duration_ms: number;
};

/** The fields of an `Exchange`. */
export interface ExchangeInit {
  conn: string;
  stream: number;
  openedBy: ExchangeParty;
  oneway: boolean;
  request: ExchangeSide;
  response: ExchangeSide;
  outcome: ExchangeOutcome;
  resetBy: ExchangeParty | null;
  code: number | null;
  reason: string | null;
  startedAt: Date;
  firstResponseMs: number | null;
  durationMs: number;
}

const ENCODER = new TextEncoder();
const DECODER = new TextDecoder();

/** One finished stream: what each side sent, how it ended and how long it took. Immutable. */
export class Exchange {
  /** `peer.id` of the connection that carried the stream. */
  readonly conn: string;
  readonly stream: number;
  readonly openedBy: ExchangeParty;
  readonly oneway: boolean;
  /** What the side that opened the stream sent. */
  readonly request: Required<ExchangeSide>;
  /** What the other side sent. */
  readonly response: Required<ExchangeSide>;
  readonly outcome: ExchangeOutcome;
  /** Who sent or caused the reset; `null` unless `outcome` is `'reset'`. */
  readonly resetBy: ExchangeParty | null;
  /** The reset code; `null` unless `outcome` is `'reset'`. */
  readonly code: number | null;
  /** The reset reason; `null` unless `outcome` is `'reset'`. */
  readonly reason: string | null;
  /** Wall-clock time at which the stream was created. */
  readonly startedAt: Date;
  /**
   * From the stream's creation to the answering side's first `data` frame (a reset does not count);
   * `null` when it sent none.
   */
  readonly firstResponseMs: number | null;
  /** From the stream's creation to the moment the exchange fired. */
  readonly durationMs: number;

  constructor(init: ExchangeInit) {
    this.conn = init.conn;
    this.stream = init.stream;
    this.openedBy = init.openedBy;
    this.oneway = init.oneway;
    this.request = frozenSide(init.request);
    this.response = frozenSide(init.response);
    this.outcome = init.outcome;
    this.resetBy = init.resetBy;
    this.code = init.code;
    this.reason = init.reason;
    this.startedAt = new Date(init.startedAt.getTime());
    this.firstResponseMs = init.firstResponseMs;
    this.durationMs = init.durationMs;
    Object.freeze(this);
  }

  /**
   * A fresh JSON-ready object. Binary values become base64 strings; the `payload` hook maps each payload, then,
   * with `trimPayloadSize`, a payload whose JSON text is longer than that many UTF-8 bytes is replaced by its
   * trimmed text.
   *
   * Throws `RangeError` for a negative or non-integer `trimPayloadSize`.
   */
  asDict(options: ExchangeDictOptions = {}): ExchangeDict {
    const limit = options.trimPayloadSize ?? null;
    if (limit !== null && !(Number.isInteger(limit) && limit >= 0)) {
      throw new RangeError(`trimPayloadSize must be a non-negative integer or null, not ${String(limit)}`);
    }
    return {
      ts: this.startedAt.toISOString(),
      conn: this.conn,
      stream: this.stream,
      opened_by: this.openedBy,
      oneway: this.oneway,
      request: sideDict(this.request, 'request', limit, options.payload ?? null),
      response: sideDict(this.response, 'response', limit, options.payload ?? null),
      outcome: this.outcome,
      reset_by: this.resetBy,
      code: this.code,
      reason: this.reason,
      first_response_ms: this.firstResponseMs === null ? null : roundMs(this.firstResponseMs),
      duration_ms: roundMs(this.durationMs),
    };
  }
}

function roundMs(value: number): number {
  return Math.round(value * 1000) / 1000;
}

function frozenSide(side: ExchangeSide): Required<ExchangeSide> {
  return Object.freeze({ ...side, payloads: Object.freeze([...side.payloads]), bytes: side.bytes ?? 0 });
}

function sideDict(
  side: Required<ExchangeSide>,
  name: ExchangeSideName,
  limit: number | null,
  hook: ((value: unknown, side: ExchangeSideName) => unknown) | null,
): ExchangeSideDict {
  return {
    headers: side.headers === null ? null : (jsonReady(side.headers) as Record<string, unknown>),
    payloads: side.payloads.map((payload) => {
      const ready = hook === null ? jsonReady(payload) : hooked(hook, jsonReady(payload), name);
      return limit === null ? ready : trimmed(ready, limit);
    }),
    payload_count: side.payloadCount,
    bytes: side.bytes,
    trailers: side.trailers === null ? null : (jsonReady(side.trailers) as Record<string, unknown>),
    ended: side.ended,
  };
}

/** The hook's result for `value`: `value` itself, changed in place, when the hook returns `undefined` or `null`. */
function hooked(hook: (value: unknown, side: ExchangeSideName) => unknown, value: unknown, name: ExchangeSideName) {
  const result = hook(value, name);
  return result === undefined || result === null ? value : jsonReady(result);
}

/** Takes the place of an object that holds itself, directly or deeper, in a JSON-ready copy. */
const CIRCULAR = '[Circular]';

/**
 * A deep copy of `value` that shares no object with it. Binary values become base64 strings; any other object
 * becomes what `JSON.stringify` writes for it: the result of its `toJSON()` (a `Date` its ISO string), else its
 * own enumerable properties (a `Map` or `Set` none). An object met again inside itself becomes `CIRCULAR`.
 */
function jsonReady(value: unknown, path: Set<object> = new Set()): unknown {
  if (value === null || typeof value !== 'object') return value;
  if (value instanceof ArrayBuffer) return base64(new Uint8Array(value));
  if (ArrayBuffer.isView(value)) return base64(new Uint8Array(value.buffer, value.byteOffset, value.byteLength));
  if (path.has(value)) return CIRCULAR;
  path.add(value);
  try {
    if (Array.isArray(value)) return value.map((item) => jsonReady(item, path));
    const toJSON = (value as { toJSON?: unknown }).toJSON;
    if (typeof toJSON === 'function') return jsonReady(toJSON.call(value, ''), path);
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, jsonReady(item, path)]));
  } finally {
    path.delete(value);
  }
}

function base64(bytes: Uint8Array): string {
  let binary = '';
  for (let start = 0; start < bytes.length; start += 0x8000) {
    binary += String.fromCharCode(...bytes.subarray(start, start + 0x8000));
  }
  return globalThis.btoa(binary);
}

/**
 * `value` itself when its compact JSON text is at most `limit` UTF-8 bytes; otherwise the first
 * `limit` bytes of that text, cut back to a character boundary, followed by `…(trimmed N bytes)…`.
 */
function trimmed(value: unknown, limit: number): unknown {
  const bytes = ENCODER.encode(jsonText(value));
  if (bytes.length <= limit) return value;
  let cut = limit;
  // A UTF-8 continuation byte (10xxxxxx) at `cut` means a character starts before it.
  while (cut > 0 && ((bytes[cut] as number) & 0xc0) === 0x80) cut -= 1;
  return `${DECODER.decode(bytes.subarray(0, cut))}…(trimmed ${bytes.length - cut} bytes)…`;
}

/**
 * `JSON.stringify(value)` with each `bigint` written as the string `String(value)`, as Python's
 * `default=str` writes a value json cannot serialise; `String(value)` for a circular reference or a
 * value `JSON.stringify` writes as nothing.
 */
function jsonText(value: unknown): string {
  try {
    const text = JSON.stringify(value, bigintAsString) as string | undefined;
    if (text !== undefined) return text;
  } catch {
    // A circular reference: falls through to `String(value)`, as Python falls back to `str(payload)`.
  }
  return String(value);
}

function bigintAsString(_key: string, item: unknown): unknown {
  return typeof item === 'bigint' ? item.toString() : item;
}

/** @internal `exchange` with each side's payloads cut to the first `maxPayloads`; `null` keeps all. */
export function limitExchange(exchange: Exchange, maxPayloads: number | null): Exchange {
  if (
    maxPayloads === null ||
    (exchange.request.payloads.length <= maxPayloads && exchange.response.payloads.length <= maxPayloads)
  ) {
    return exchange;
  }
  const cut = (side: Required<ExchangeSide>): Required<ExchangeSide> => ({
    ...side,
    payloads: side.payloads.slice(0, maxPayloads),
  });
  return new Exchange({ ...exchange, request: cut(exchange.request), response: cut(exchange.response) });
}

/** @internal Throw `RangeError` unless `maxPayloads` is a non-negative integer or `null`. */
export function checkMaxPayloads(maxPayloads: number | null): void {
  if (maxPayloads !== null && !(Number.isInteger(maxPayloads) && maxPayloads >= 0)) {
    throw new RangeError(`maxPayloads must be a non-negative integer or null, not ${String(maxPayloads)}`);
  }
}

/** @internal What one side has sent so far. */
export class SideRecord {
  headers: Record<string, unknown> | null = null;
  readonly payloads: unknown[] = [];
  payloadCount = 0;
  /** Payload bytes of the side's frames, added by the peer as it writes or receives them. */
  bytes = 0;
  trailers: Record<string, unknown> | null = null;
  ended = false;

  constructor(private readonly limit: number | null) {}

  payload(value: unknown): void {
    this.payloadCount += 1;
    if (this.limit === null || this.payloads.length < this.limit) this.payloads.push(value);
  }

  end(trailers: Record<string, unknown> | null | undefined): void {
    this.ended = true;
    if (trailers !== null && trailers !== undefined) this.trailers = trailers;
  }
}

/**
 * @internal Records one stream while it is live: `local` is what this peer sent, `remote` what it
 * received. Created by the peer with the stream, and only while an `onExchange` handler is registered.
 */
export class ExchangeRecorder {
  readonly local: SideRecord;
  readonly remote: SideRecord;
  private readonly startedAt = new Date();
  private readonly startMs = globalThis.performance.now();
  private firstResponseMs: number | null = null;
  private cause: 'normal' | StreamReset = 'normal';
  private resetBy: ExchangeParty = 'local';

  /** `performance.now()` at which the stream left the peer's stream table; `null` while it is live. */
  endedMs: number | null = null;
  /** Whether the connection ended before every frame this peer queued on the stream was written. */
  unwritten = false;

  constructor(
    private readonly conn: string,
    limit: number | null,
  ) {
    this.local = new SideRecord(limit);
    this.remote = new SideRecord(limit);
  }

  /** Stamp the answering side's first `data` frame; later calls are ignored. */
  answered(): void {
    if (this.firstResponseMs === null) this.firstResponseMs = globalThis.performance.now() - this.startMs;
  }

  /** How the stream closed: `'normal'`, or the failure and which side reset it. */
  settle(cause: 'normal' | StreamReset, resetBy: ExchangeParty = 'local'): void {
    this.cause = cause;
    this.resetBy = resetBy;
  }

  /** The `Exchange` of the closed stream, with every recorded payload. */
  finish(stream: { readonly id: number; readonly local: boolean; readonly oneway: boolean }): Exchange {
    const durationMs = (this.endedMs ?? globalThis.performance.now()) - this.startMs;
    const opener = stream.local ? this.local : this.remote;
    const answerer = stream.local ? this.remote : this.local;
    let outcome: ExchangeOutcome = 'ok';
    if (this.cause !== 'normal') {
      outcome = this.resetBy === 'local' && this.cause instanceof ConnectionLost ? 'lost' : 'reset';
    } else if (this.unwritten) {
      outcome = 'lost';
    }
    const reset = outcome === 'reset' && this.cause !== 'normal' ? this.cause : null;
    return new Exchange({
      conn: this.conn,
      stream: stream.id,
      openedBy: stream.local ? 'local' : 'remote',
      oneway: stream.oneway,
      request: sideOf(opener),
      response: sideOf(answerer),
      outcome,
      resetBy: reset === null ? null : this.resetBy,
      code: reset === null ? null : reset.code,
      reason: reset === null ? null : reset.reason,
      startedAt: this.startedAt,
      firstResponseMs: this.firstResponseMs,
      durationMs,
    });
  }
}

function sideOf(record: SideRecord): ExchangeSide {
  return {
    headers: record.headers,
    payloads: record.payloads,
    payloadCount: record.payloadCount,
    trailers: record.trailers,
    ended: record.ended,
    bytes: record.bytes,
  };
}
