/**
 * Subpath export `muxws/msgpack`: the msgpack binary codec (WSM-CDC-006/007/008/030).
 *
 * `@msgpack/msgpack` is an optional peer dependency, reachable only through this subpath
 * (WSM-PKG-003). The browser entry point does not import this file, so a bundle that does not import
 * `muxws/msgpack` does not contain msgpack. This module has no side effects and does not call
 * `registerCodec` (WSM-CDC-014); a module with import-time side effects cannot be tree-shaken
 * regardless of `"sideEffects": false`. The application calls
 * `registerCodec('msgpack', new MsgpackCodec())` during bootstrap. There is no dynamic import and no
 * check for whether the package is installed (WSM-CDC-013).
 *
 * Encoded bytes are not pinned in fixtures (WSM-CDC-006): this library and Python's `msgpack` choose
 * integer widths and map formats differently, and both encodings are valid. Tests assert round-trips
 * only.
 */

import { decode as msgpackDecode, encode as msgpackEncode, Encoder, type DecoderOptions } from '@msgpack/msgpack';

import type { Codec } from './codec';
import { ProtocolError } from './errors';
import { type Frame, fromMapping, toMapping } from './frames';

export { VERSION } from './version';

/**
 * `rawStrings: false` decodes a msgpack string to a `string` (Python's `raw=False`); `useBigInt64:
 * false` decodes int64 to a `number`, as the JSON codec does. Map keys decode as strings: `{1: 'a'}`
 * becomes `{'1': 'a'}`, unlike in Python.
 */
const DECODE_OPTIONS: DecoderOptions = { rawStrings: false, useBigInt64: false };

/**
 * Copy the encoder's output out of its scratch buffer.
 *
 * `encode()` returns `encodeSharedRef()`, a subarray of the encoder's reused internal buffer (initially
 * 2048 bytes). Sending `bytes.buffer` directly would send the whole internal buffer, which the remote
 * rejects as trailing data, and would alias memory that the next `encode()` overwrites.
 */
function toBuffer(bytes: Uint8Array): ArrayBuffer {
  return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer;
}

/**
 * The nesting limit of `@msgpack/msgpack`'s encoder (its default `maxDepth`). The top-level value is at
 * depth 1; a value deeper than this throws the encoder's own error, also inside a `Map`, which the
 * encoder does not see as one value (WSM-CDC-030).
 */
const MAX_DEPTH = 100;

/** A payload `Map` prepared for encoding as a msgpack map: its keys, and its values after `prepare`. */
class MapEntries {
  constructor(
    readonly keys: (string | number)[],
    readonly values: unknown[],
  ) {}
}

/** Containers that hold a `MapEntries` at any depth, the `MapEntries` themselves included. */
type MapHolders = WeakSet<object>;

function holdsMap(value: unknown, holders: MapHolders): boolean {
  return value !== null && typeof value === 'object' && holders.has(value);
}

/**
 * Prepare a payload for the encoder, which writes a bare `ArrayBuffer`, a `Map` and a `Set` as an
 * empty map.
 *
 * Every `ArrayBuffer` becomes a `Uint8Array` (WSM-CDC-008) and every `Map` a `MapEntries`, added to
 * `holders` with every container above it (WSM-CDC-030). A `Set`, a map key that is not a string or a
 * number, and an invalid `Date` (WSM-CDC-031) throw `TypeError`; a value deeper than `MAX_DEPTH` throws
 * the encoder's `Error`. Subtrees without any of these are returned as they are, not copied.
 */
function prepare(value: unknown, holders: MapHolders, depth: number): unknown {
  if (depth > MAX_DEPTH) throw new Error(`Too deep objects in depth ${depth}`);
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  if (ArrayBuffer.isView(value)) return value;
  if (value instanceof Date) {
    if (Number.isNaN(value.getTime())) {
      throw new TypeError('the msgpack codec cannot encode an invalid Date: it names no instant (WSM-CDC-031)');
    }
    return value;
  }

  if (value instanceof Set) {
    throw new TypeError('the msgpack codec cannot encode a Set: msgpack has no set type (WSM-CDC-030)');
  }

  if (value instanceof Map) {
    const keys: (string | number)[] = [];
    const values: unknown[] = [];
    (value as Map<unknown, unknown>).forEach((item, key) => {
      if (typeof key !== 'string' && typeof key !== 'number') {
        throw new TypeError(
          `the msgpack codec cannot encode a Map key of type ${key === null ? 'null' : typeof key}: ` +
            'map keys must be strings or numbers (WSM-CDC-030)',
        );
      }
      keys.push(key);
      values.push(prepare(item, holders, depth + 1));
    });
    const node = new MapEntries(keys, values);
    holders.add(node);
    return node;
  }

  if (Array.isArray(value)) {
    const mapped = value.map((item) => prepare(item, holders, depth + 1));
    const result = mapped.some((item, index) => item !== value[index]) ? mapped : value;
    if (mapped.some((item) => holdsMap(item, holders))) holders.add(result);
    return result;
  }

  if (value !== null && typeof value === 'object') {
    const entries = Object.entries(value as Record<string, unknown>);
    const mapped = entries.map(([key, item]) => [key, prepare(item, holders, depth + 1)] as const);
    const result = mapped.every(([, item], index) => item === entries[index][1]) ? value : Object.fromEntries(mapped);
    if (mapped.some(([, item]) => holdsMap(item, holders))) holders.add(result);
    return result;
  }

  return value;
}

/**
 * The bytes of one encoded payload, written in place.
 *
 * Every piece is encoded by one `Encoder` into its scratch buffer (`encodeSharedRef`) and copied here
 * at once, so no buffer is allocated per piece.
 */
class Output {
  private bytes = new Uint8Array(2048);
  private length = 0;

  constructor(private readonly encoder: Encoder) {}

  /** Append a msgpack array or map header for `size` elements. */
  header(size: number, fix: number, size16: number, size32: number): void {
    if (size < 16) {
      this.reserve(1);
      this.bytes[this.length++] = fix + size;
    } else if (size < 0x10000) {
      this.reserve(3);
      this.bytes[this.length++] = size16;
      this.bytes[this.length++] = size >>> 8;
      this.bytes[this.length++] = size & 0xff;
    } else {
      this.reserve(5);
      this.bytes[this.length++] = size32;
      this.bytes[this.length++] = size >>> 24;
      this.bytes[this.length++] = (size >>> 16) & 0xff;
      this.bytes[this.length++] = (size >>> 8) & 0xff;
      this.bytes[this.length++] = size & 0xff;
    }
  }

  /** Append the encoder's encoding of `value`. */
  value(value: unknown): void {
    const chunk = this.encoder.encodeSharedRef(value);
    this.reserve(chunk.byteLength);
    this.bytes.set(chunk, this.length);
    this.length += chunk.byteLength;
  }

  private reserve(size: number): void {
    const needed = this.length + size;
    if (needed <= this.bytes.byteLength) return;
    const grown = new Uint8Array(Math.max(needed, this.bytes.byteLength * 2));
    grown.set(this.bytes.subarray(0, this.length));
    this.bytes = grown;
  }

  /** The bytes written, in a buffer of their own. */
  toBuffer(): ArrayBuffer {
    return this.bytes.buffer.slice(0, this.length);
  }
}

/**
 * Append the encoding of a prepared value to `out`.
 *
 * The encoder writes every map key as a string, so a container holding a `MapEntries` is written
 * here header by header; every other subtree goes to the encoder whole.
 */
function packInto(value: unknown, holders: MapHolders, out: Output): void {
  if (!holdsMap(value, holders)) {
    out.value(value);
  } else if (value instanceof MapEntries) {
    out.header(value.keys.length, 0x80, 0xde, 0xdf);
    value.keys.forEach((key, index) => {
      out.value(key);
      packInto(value.values[index], holders, out);
    });
  } else if (Array.isArray(value)) {
    out.header(value.length, 0x90, 0xdc, 0xdd);
    value.forEach((item) => packInto(item, holders, out));
  } else {
    const entries = Object.entries(value as Record<string, unknown>);
    out.header(entries.length, 0x80, 0xde, 0xdf);
    entries.forEach(([key, item]) => {
      out.value(key);
      packInto(item, holders, out);
    });
  }
}

/** Encode a payload or a frame mapping into a buffer of its own. */
function pack(value: unknown): ArrayBuffer {
  const holders: MapHolders = new WeakSet();
  const prepared = prepare(value, holders, 1);
  if (!holdsMap(prepared, holders)) return toBuffer(msgpackEncode(prepared));

  const out = new Output(new Encoder());
  packInto(prepared, holders, out);
  return out.toBuffer();
}

/**
 * Re-type every decoded `bin` (a `Uint8Array`) as an `ArrayBuffer`, this implementation's
 * representation of bytes (WSM-CDC-008). A decoded timestamp extension stays a `Date` (WSM-CDC-031).
 */
function asArrayBuffers(value: unknown): unknown {
  if (value instanceof Uint8Array) return toBuffer(value);
  if (value instanceof Date) return value;
  if (Array.isArray(value)) return value.map((item) => asArrayBuffers(item));
  if (value !== null && typeof value === 'object') {
    const out: Record<string, unknown> = {};
    Object.entries(value as Record<string, unknown>).forEach(([key, item]) => {
      out[key] = asArrayBuffers(item);
    });
    return out;
  }
  return value;
}

/**
 * Decode one msgpack value, turning every library failure into a `ProtocolError`.
 *
 * A conforming peer never sends a text message on a binary-codec connection: it chooses `sendBytes`
 * from the declared `binary` flag (WSM-CDC-002). A `string` here means the remote sent a text
 * message; the original bytes cannot be recovered from it, so it is a `ProtocolError`
 * (WSM-FRM-005).
 */
function unpack(data: string | ArrayBuffer, what: string): unknown {
  if (typeof data === 'string') {
    throw new ProtocolError(
      `the msgpack codec was handed a text ${what}: msgpack is a binary codec and a text WebSocket ` +
        'message cannot carry it (WSM-CDC-002, WSM-FRM-005)',
    );
  }
  try {
    return asArrayBuffers(msgpackDecode(data, DECODE_OPTIONS));
  } catch (error) {
    throw new ProtocolError(
      `the msgpack codec could not decode the ${what}: ${(error as Error).message} (WSM-FRM-005)`,
    );
  }
}

/** `Codec` implementation over `@msgpack/msgpack`. */
export class MsgpackCodec implements Codec {
  readonly name = 'msgpack';
  /**
   * Declared by the codec (WSM-CDC-002). The peer reads this to choose `sendBytes`; it does not
   * inspect the value `encode` returns.
   */
  readonly binary = true;

  encode(frame: Frame): ArrayBuffer {
    return pack(toMapping(frame));
  }

  decode(message: string | ArrayBuffer): Frame {
    const mapping = unpack(message, 'message');
    if (mapping === null || typeof mapping !== 'object' || Array.isArray(mapping) || mapping instanceof ArrayBuffer) {
      throw new ProtocolError(`a frame must decode to a map, got ${describe(mapping)} (WSM-FRM-005)`);
    }
    return fromMapping(mapping as Record<string, unknown>);
  }

  encodePayload(payload: unknown): ArrayBuffer {
    return pack(payload);
  }

  decodePayload(data: string | ArrayBuffer): unknown {
    return unpack(data, 'reassembled payload');
  }
}

function describe(value: unknown): string {
  if (value === null) return 'null';
  if (value instanceof ArrayBuffer) return 'bytes';
  if (Array.isArray(value)) return 'array';
  return typeof value;
}
