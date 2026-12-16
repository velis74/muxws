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

import { decode as msgpackDecode, encode as msgpackEncode, type DecoderOptions } from '@msgpack/msgpack';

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

/** A payload `Map` with its entries prepared for encoding as a msgpack map (WSM-CDC-030). */
class MapEntries {
  constructor(readonly entries: [unknown, unknown][]) {}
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
 * `holders` with every container above it (WSM-CDC-030). A `Set` or a map key that is not a string or
 * a number throws `TypeError`. Subtrees without any of these are returned as they are, not copied.
 */
function prepare(value: unknown, holders: MapHolders): unknown {
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  if (ArrayBuffer.isView(value)) return value;

  if (value instanceof Set) {
    throw new TypeError('the msgpack codec cannot encode a Set: msgpack has no set type (WSM-CDC-030)');
  }

  if (value instanceof Map) {
    const entries = [...(value as Map<unknown, unknown>)].map(([key, item]): [unknown, unknown] => {
      if (typeof key !== 'string' && typeof key !== 'number') {
        throw new TypeError(
          `the msgpack codec cannot encode a Map key of type ${key === null ? 'null' : typeof key}: ` +
            'map keys must be strings or numbers (WSM-CDC-030)',
        );
      }
      return [key, prepare(item, holders)];
    });
    const node = new MapEntries(entries);
    holders.add(node);
    return node;
  }

  if (Array.isArray(value)) {
    const mapped = value.map((item) => prepare(item, holders));
    const result = mapped.some((item, index) => item !== value[index]) ? mapped : value;
    if (mapped.some((item) => holdsMap(item, holders))) holders.add(result);
    return result;
  }

  if (value !== null && typeof value === 'object') {
    const entries = Object.entries(value as Record<string, unknown>);
    const mapped = entries.map(([key, item]) => [key, prepare(item, holders)] as const);
    const result = mapped.every(([, item], index) => item === entries[index][1]) ? value : Object.fromEntries(mapped);
    if (mapped.some(([, item]) => holdsMap(item, holders))) holders.add(result);
    return result;
  }

  return value;
}

/** A msgpack array or map header for `size` elements. */
function header(size: number, fix: number, size16: number, size32: number): Uint8Array {
  if (size < 16) return Uint8Array.of(fix + size);
  if (size < 0x10000) return Uint8Array.of(size16, size >>> 8, size & 0xff);
  return Uint8Array.of(size32, size >>> 24, (size >>> 16) & 0xff, (size >>> 8) & 0xff, size & 0xff);
}

/**
 * Append the encoding of a prepared value to `chunks`.
 *
 * The encoder writes every map key as a string, so a container holding a `MapEntries` is written
 * here header by header; every other subtree goes to the encoder whole.
 */
function packInto(value: unknown, holders: MapHolders, chunks: Uint8Array[]): void {
  if (!holdsMap(value, holders)) {
    chunks.push(msgpackEncode(value));
  } else if (value instanceof MapEntries) {
    chunks.push(header(value.entries.length, 0x80, 0xde, 0xdf));
    value.entries.forEach(([key, item]) => {
      chunks.push(msgpackEncode(key));
      packInto(item, holders, chunks);
    });
  } else if (Array.isArray(value)) {
    chunks.push(header(value.length, 0x90, 0xdc, 0xdd));
    value.forEach((item) => packInto(item, holders, chunks));
  } else {
    const entries = Object.entries(value as Record<string, unknown>);
    chunks.push(header(entries.length, 0x80, 0xde, 0xdf));
    entries.forEach(([key, item]) => {
      chunks.push(msgpackEncode(key));
      packInto(item, holders, chunks);
    });
  }
}

/** Encode a payload or a frame mapping into a buffer of its own. */
function pack(value: unknown): ArrayBuffer {
  const holders: MapHolders = new WeakSet();
  const prepared = prepare(value, holders);
  if (!holdsMap(prepared, holders)) return toBuffer(msgpackEncode(prepared));

  const chunks: Uint8Array[] = [];
  packInto(prepared, holders, chunks);
  const out = new Uint8Array(chunks.reduce((total, chunk) => total + chunk.byteLength, 0));
  chunks.reduce((offset, chunk) => {
    out.set(chunk, offset);
    return offset + chunk.byteLength;
  }, 0);
  return out.buffer;
}

/**
 * Re-type every decoded `bin` (a `Uint8Array`) as an `ArrayBuffer`, this implementation's
 * representation of bytes (WSM-CDC-008).
 */
function asArrayBuffers(value: unknown): unknown {
  if (value instanceof Uint8Array) return toBuffer(value);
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
