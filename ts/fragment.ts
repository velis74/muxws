/**
 * Fragmentation: the splitter and the assembler, as pure functions (§4).
 *
 * Mirrors `muxws/fragment.py` line for line. Both implementations must split at the same boundaries
 * (WSM-FRG-016), so the reservation, the codepoint boundary and the binary search are computed the
 * same way and in the same order as in Python.
 *
 * This module performs no I/O.
 */

import type { Codec } from './codec';
import { ProtocolError } from './errors';
import { ABSENT, type Frame } from './frames';

/**
 * The largest encoded message a sender may emit, in bytes. A protocol constant: it is not negotiated,
 * announced or configurable (WSM-FRG-004). A receiver accepts messages up to this size and may accept
 * larger ones; a sender always fragments at this size.
 */
export const MAX_FRAME_BYTES = 65_536;

const TEXT_ENCODER = new TextEncoder();
/**
 * Decodes slices of an encoded payload. `ignoreBOM: true` keeps a leading U+FEFF; the default strips
 * it, so a fragment starting with that codepoint would lose a character and the two implementations
 * would carry different payloads (WSM-FRG-016). `fatal: true` makes a cut inside a multi-byte
 * sequence throw instead of yielding U+FFFD, as `bytes.decode("utf-8")` does in Python.
 */
const TEXT_DECODER = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

/**
 * Byte length of an encoded message: UTF-8 for text, buffer length for bytes.
 *
 * `String.prototype.length` counts UTF-16 code units, which differs from the UTF-8 byte count for
 * any non-ASCII character; WSM-FRG-002 therefore requires `TextEncoder`. Measuring with `.length`
 * would let non-ASCII text exceed the cap on the wire.
 */
export function encodedLength(message: string | ArrayBuffer): number {
  if (typeof message === 'string') return TEXT_ENCODER.encode(message).length;
  return message.byteLength;
}

/** The envelope budget the sender sets aside before slicing (WSM-FRG-013). */
function reservation(cap: number): number {
  return Math.min(512, Math.floor(cap / 2));
}

/**
 * The encoded payload as bytes, plus whether cuts must fall on codepoint boundaries.
 *
 * Text and binary codecs both slice a byte array; only the indivisible unit differs (WSM-FRG-012).
 * Text is UTF-8-encoded once, and every offset is a byte offset into that encoding, the index space
 * both implementations use (WSM-FRG-016). Indexing a JavaScript string would use UTF-16 code units,
 * split surrogate pairs, and match neither the wire bytes nor the Python implementation.
 *
 * A text codec's encoded payload must be well-formed Unicode. `TextEncoder` replaces an unpaired
 * surrogate with U+FFFD, so the fragments carry the replacement character; Python cannot encode such
 * a payload. `JsonCodec` escapes lone surrogates as ASCII, so its output is always well-formed.
 */
export interface Encoded {
  bytes: Uint8Array;
  text: boolean;
}

function encodedForm(encoded: string | ArrayBuffer): Encoded {
  if (typeof encoded === 'string') return { bytes: TEXT_ENCODER.encode(encoded), text: true };
  return { bytes: new Uint8Array(encoded), text: false };
}

/** Rebuild a slice of `units` in the codec's own representation. */
function sliceUnits(units: Encoded, start: number, count: number): string | ArrayBuffer {
  if (units.text) return TEXT_DECODER.decode(units.bytes.subarray(start, start + count));
  return units.bytes.slice(start, start + count).buffer as ArrayBuffer;
}

/** A UTF-8 continuation byte: the second, third or fourth byte of a multi-byte sequence. */
function isContinuation(byte: number): boolean {
  return (byte & 0xc0) === 0x80;
}

/**
 * The largest cut at or before `start + limit` bytes that the codec can represent: under a text codec a
 * cut inside a multi-byte UTF-8 sequence moves back to the start of that sequence, because a JSON string
 * cannot hold part of a codepoint. Returns 0 when nothing fits.
 */
export function boundaryWithin(units: Encoded, start: number, limit: number): number {
  let cut = Math.min(start + limit, units.bytes.length);
  if (units.text) {
    while (cut > start && cut < units.bytes.length && isContinuation(units.bytes[cut])) cut -= 1;
  }
  return cut - start;
}

/** The width in bytes of the indivisible unit at `start`: a byte, or a whole codepoint. */
function firstUnitWidth(units: Encoded, start: number): number {
  let cut = start + 1;
  if (units.text) {
    while (cut < units.bytes.length && isContinuation(units.bytes[cut])) cut += 1;
  }
  return cut - start;
}

/** How many bytes at `start` fit into `budget`, always at least one indivisible unit. */
function unitsWithinBudget(units: Encoded, start: number, budget: number): number {
  return boundaryWithin(units, start, budget) || firstUnitWidth(units, start);
}

/**
 * Build one fragment frame.
 *
 * `headers` are carried only on the first fragment and are never split (WSM-FRG-021); `end` and
 * `trailers` only on the last (WSM-FRG-020); `more` is true on every fragment except the last.
 */
function fragmentFrame(source: Frame, chunk: string | ArrayBuffer, options: { first: boolean; last: boolean }): Frame {
  return {
    type: source.type,
    stream: source.stream ?? null,
    payload: ABSENT,
    fragment: chunk,
    more: !options.last,
    headers: options.first ? (source.headers ?? null) : null,
    end: options.last ? (source.end ?? false) : false,
    trailers: options.last ? (source.trailers ?? null) : null,
    code: source.code ?? null,
    reason: source.reason ?? null,
    nonce: source.nonce ?? null,
    last_stream: source.last_stream ?? null,
    oneway: options.first ? (source.oneway ?? false) : false,
  };
}

/**
 * The error for a closing fragment that exceeds the cap even with an empty payload slice.
 *
 * `end` and `trailers` are carried on the final fragment and cannot be fragmented (WSM-FRG-020), as
 * `headers` cannot (WSM-FRG-021). If they do not fit, no valid split exists; without this error the
 * splitter would not terminate.
 */
function closingFloorError(cap: number): ProtocolError {
  return new ProtocolError(
    `a frame cap of ${cap} bytes cannot hold this frame's closing envelope; \`trailers\` ride the ` +
      'final fragment whole and are never fragmented (WSM-FRG-020/034)',
  );
}

function floorError(cap: number): ProtocolError {
  return new ProtocolError(
    `a frame cap of ${cap} bytes cannot hold this frame's envelope plus one indivisible unit of ` +
      'payload; raise the cap (WSM-FRG-034)',
  );
}

/**
 * Largest slice at `position` whose non-final fragment frame still fits under `cap`, in bytes: the
 * verify-and-re-split step of WSM-FRG-014 as a deterministic binary search over byte limits
 * (WSM-FRG-016). Returns 0 when not even one unit fits.
 */
function largestFittingCount(
  source: Frame,
  units: Encoded,
  position: number,
  ceiling: number,
  options: { first: boolean; cap: number; codec: Codec },
): number {
  let low = 1;
  let high = ceiling;
  let best = 0;
  while (low <= high) {
    const middle = Math.floor((low + high) / 2);
    const count = boundaryWithin(units, position, middle);
    const probe = fragmentFrame(source, sliceUnits(units, position, count), { first: options.first, last: false });
    if (encodedLength(options.codec.encode(probe)) <= options.cap) {
      best = count;
      low = middle + 1;
    } else {
      high = middle - 1;
    }
  }
  return best;
}

/** All fragments as an array: `iterFragments` collected eagerly. */
export function splitFrame(frame: Frame, cap: number = MAX_FRAME_BYTES, codec?: Codec): Frame[] {
  return [...iterFragments(frame, cap, codec)];
}

/**
 * Yield `frame` if it fits under `cap`, otherwise the fragment frames that replace it, lazily: fragment
 * n+1 is sliced only after fragment n has been consumed (WSM-FRG-018/019). A pure function of
 * `(frame, cap, codec)` (WSM-FRG-015). The codec's encoded payload is sliced, and each slice is sized
 * with an envelope reservation and re-split if its frame exceeds `cap` (WSM-FRG-011/013/014).
 */
export function* iterFragments(frame: Frame, cap: number = MAX_FRAME_BYTES, codec?: Codec): Generator<Frame> {
  for (const [fragment] of encodeFragments(frame, cap, codec)) yield fragment;
}

/**
 * A frame encoded by the call that sends it (`prepareFrame`).
 *
 * `message` is the encoded frame when it fits under the cap; otherwise `payload` is the encoded payload
 * the fragments are sliced from. `frame` carries the payload only when `prepareFrame` was asked to keep
 * it; the writer needs the other fields only. `payloadBytes` is the length of the payload's encoding
 * inside `message`, when `prepareFrame` was asked to count it.
 */
export class EncodedFrame {
  constructor(
    readonly frame: Frame,
    readonly message: string | ArrayBuffer | null,
    readonly payload: string | ArrayBuffer | null,
    readonly payloadBytes: number | null = null,
  ) {}
}

/** The frame of a queued item. */
export function frameOf(item: Frame | EncodedFrame): Frame {
  return item instanceof EncodedFrame ? item.frame : item;
}

/**
 * Copy the plain objects, arrays, `Map`s and binary values in `value`; other values are kept as they
 * are. Headers and trailers of a fragmented frame are copied so its fragments carry them as they were.
 */
function copied(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(copied);
  if (value instanceof Map) return new Map([...value].map(([key, item]) => [key, copied(item)]));
  if (value instanceof ArrayBuffer) return value.slice(0);
  if (ArrayBuffer.isView(value)) return new Uint8Array(value.buffer, value.byteOffset, value.byteLength).slice();
  if (value !== null && typeof value === 'object' && Object.getPrototypeOf(value) === Object.prototype) {
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, copied(item)]));
  }
  return value;
}

/**
 * Encode `frame` now, and check that the fragmenter can send it (WSM-ERR-017).
 *
 * The payload is encoded once: a frame over the cap is sliced from the payload's bytes inside the
 * frame's encoding. Throws the codec's error for a value it cannot encode, and `ProtocolError` for a
 * frame over the cap that has no payload, or whose headers or trailers do not fit in one fragment
 * (WSM-FRG-020/021). A frame over the cap keeps copies of its headers and trailers (plain objects,
 * arrays, `Map`s, binary values), so its fragments carry them as they were at this call. Unless
 * `keepPayload`, the returned frame has no payload. With `countPayload`, a frame that fits under the cap
 * carries the length of its payload's encoding (`EncodedFrame.payloadBytes`).
 */
export function prepareFrame(
  source: Frame,
  cap: number,
  codec: Codec,
  keepPayload = false,
  countPayload = false,
): EncodedFrame {
  const message = codec.encode(source);
  const size = encodedLength(message);
  if (size <= cap) {
    const hasPayload = source.payload !== ABSENT && source.payload !== undefined;
    const payloadBytes = countPayload && hasPayload ? payloadLengthIn(message, size, source, codec) : null;
    const kept = keepPayload || source.payload === ABSENT ? source : { ...source, payload: ABSENT };
    return new EncodedFrame(kept, message, null, payloadBytes);
  }
  if (source.payload === ABSENT || source.payload === undefined) throw headersError(source, cap);
  const payload = payloadIn(message, source, codec);
  const headers = copied(source.headers ?? null) as Frame['headers'];
  const trailers = copied(source.trailers ?? null) as Frame['trailers'];
  const frame: Frame = { ...source, payload: ABSENT, headers, trailers };
  const units = encodedForm(payload);
  const total = units.bytes.length;
  if (total <= cap) {
    const whole = fragmentFrame(frame, sliceUnits(units, 0, total), { first: true, last: true });
    if (encodedLength(codec.encode(whole)) <= cap) return new EncodedFrame(frame, null, payload);
  }
  if (total > 0) {
    const unit = sliceUnits(units, 0, firstUnitWidth(units, 0));
    const first = fragmentFrame(frame, unit, { first: true, last: false });
    if (encodedLength(codec.encode(first)) > cap) throw headersError(frame, cap);
  }
  const closing = fragmentFrame(frame, sliceUnits(units, total, 0), { first: false, last: true });
  if (encodedLength(codec.encode(closing)) > cap) throw closingFloorError(cap);
  return new EncodedFrame(frame, null, payload);
}

/** The units of an encoded message: UTF-16 code units of a string, bytes of a buffer. */
function unitsOf(message: string | ArrayBuffer): string | Uint8Array {
  return typeof message === 'string' ? message : new Uint8Array(message);
}

/**
 * The encoded payload inside `message`, the encoding of `frame`.
 *
 * A codec writes `encodePayload`'s output in a frame's payload position (`Codec.encodePayload`). The
 * frame is encoded with two stand-in payloads whose encodings differ in their first and last unit; the
 * envelope around the payload is what the two encodings share at both ends. A codec whose output does
 * not match that has its payload encoded again.
 */
function payloadIn(message: string | ArrayBuffer, frame: Frame, codec: Codec): string | ArrayBuffer {
  const span = payloadSpan(message, frame, codec);
  if (span === null) return codec.encodePayload(frame.payload);
  const [head, tail] = span;
  if (typeof message === 'string') return message.slice(head, message.length - tail);
  return message.slice(head, message.byteLength - tail);
}

/** `encodedLength` of `payloadIn(message, frame, codec)`, without copying the payload; `size` is `message`'s. */
function payloadLengthIn(message: string | ArrayBuffer, size: number, frame: Frame, codec: Codec): number {
  const span = payloadSpan(message, frame, codec);
  if (span === null) return encodedLength(codec.encodePayload(frame.payload));
  const [head, tail] = span;
  if (typeof message !== 'string') return size - head - tail;
  return size - encodedLength(message.slice(0, head)) - encodedLength(message.slice(message.length - tail));
}

/**
 * The envelope's length before and after the payload in `message`, in units; null when the codec does not
 * match. The span must cut each stand-in's own `encodePayload` output out of its encoding: an envelope that
 * depends on the payload (a length prefix) is not located this way.
 */
function payloadSpan(message: string | ArrayBuffer, frame: Frame, codec: Codec): [number, number] | null {
  const left = unitsOf(codec.encode({ ...frame, payload: null }));
  const right = unitsOf(codec.encode({ ...frame, payload: 0 }));
  const whole = unitsOf(message);
  const limit = Math.min(left.length, right.length);
  let head = 0;
  while (head < limit && left[head] === right[head]) head += 1;
  let tail = 0;
  while (tail < limit && left[left.length - 1 - tail] === right[right.length - 1 - tail]) tail += 1;
  let matches = head + tail < left.length && head + tail <= whole.length;
  for (let index = 0; matches && index < head; index += 1) matches = whole[index] === left[index];
  for (let index = 1; matches && index <= tail; index += 1) {
    matches = whole[whole.length - index] === left[left.length - index];
  }
  matches =
    matches &&
    sameUnits(left, head, left.length - tail, unitsOf(codec.encodePayload(null))) &&
    sameUnits(right, head, right.length - tail, unitsOf(codec.encodePayload(0)));
  return matches ? [head, tail] : null;
}

/** Whether `units[start..end)` equals `expected`. */
function sameUnits(units: string | Uint8Array, start: number, end: number, expected: string | Uint8Array): boolean {
  if (end - start !== expected.length) return false;
  for (let index = 0; index < expected.length; index += 1) {
    if (units[start + index] !== expected[index]) return false;
  }
  return true;
}

/** WSM-FRG-021: the headers do not fit in one fragment, and headers are never fragmented. */
function headersError(frame: Frame, cap: number): ProtocolError {
  return new ProtocolError(
    `frame '${frame.type}' exceeds the ${cap}-byte cap and its headers do not fit in one fragment; ` +
      'headers are never fragmented (WSM-FRG-021)',
  );
}

/**
 * `iterFragments` with each frame's encoded message: what the writer puts on the socket. An
 * `EncodedFrame` is not encoded again: its message is yielded as it is, or its encoded payload is sliced.
 * The third item is the length of the payload's encoding in the message: a fragment's length, an
 * `EncodedFrame`'s `payloadBytes`, otherwise null.
 */
export function* encodeFragments(
  item: Frame | EncodedFrame,
  cap: number = MAX_FRAME_BYTES,
  codec?: Codec,
): Generator<[Frame, string | ArrayBuffer, number | null]> {
  if (codec === undefined) {
    throw new ProtocolError('splitFrame requires a codec: fragment boundaries are defined over its output');
  }
  if (cap < 2) {
    throw new ProtocolError(`a frame cap of ${cap} bytes is too small to hold any frame (WSM-FRG-034)`);
  }

  const frame = frameOf(item);
  let encoded = item instanceof EncodedFrame ? item.payload : null;
  if (encoded === null) {
    const given = item instanceof EncodedFrame ? item.message : null;
    const message = given ?? codec.encode(frame);
    if (encodedLength(message) <= cap) {
      yield [frame, message, item instanceof EncodedFrame ? item.payloadBytes : null];
      return;
    }
    if (frame.payload === ABSENT || frame.payload === undefined) {
      throw new ProtocolError(
        `frame '${frame.type}' exceeds the ${cap}-byte cap but carries no payload to fragment; ` +
          'headers are never fragmented (WSM-FRG-021)',
      );
    }
    encoded = codec.encodePayload(frame.payload);
  }

  const units = encodedForm(encoded);
  const total = units.bytes.length;
  const budget = Math.max(1, cap - reservation(cap));

  let position = 0;
  let emitted = 0;

  for (;;) {
    // First, try the whole remainder as the closing fragment. It carries `end` and `trailers`, so it
    // is measured separately from a middle fragment. This runs on every pass, including when the
    // payload is fully consumed: the sequence ends with a `more: false` fragment, which may carry no
    // bytes.
    const first = emitted === 0;
    // The encoded closing frame is never shorter than the remainder, so the encode is skipped when
    // the remainder alone exceeds the cap. Encoding it on every pass would be quadratic in payload
    // size.
    if (total - position <= cap) {
      const tail = fragmentFrame(frame, sliceUnits(units, position, total - position), { first, last: true });
      const message = codec.encode(tail);
      if (encodedLength(message) <= cap) {
        yield [tail, message, total - position];
        return;
      }
    }

    if (position >= total) throw closingFloorError(cap);

    // Otherwise a middle fragment, sized with the envelope reservation (WSM-FRG-013),
    let count = unitsWithinBudget(units, position, budget);
    let candidate = fragmentFrame(frame, sliceUnits(units, position, count), { first, last: false });
    let message = codec.encode(candidate);

    // then verified and re-split if the encoded frame exceeds the cap (WSM-FRG-014).
    if (encodedLength(message) > cap) {
      count = largestFittingCount(frame, units, position, count, { first, cap, codec });
      if (count === 0) throw floorError(cap);
      candidate = fragmentFrame(frame, sliceUnits(units, position, count), { first, last: false });
      message = codec.encode(candidate);
    }

    yield [candidate, message, count];
    emitted += 1;
    position += count;
  }
}

/**
 * Receive side: concatenates `fragment` values and decodes the payload after the last one.
 *
 * `feed()` returns `ABSENT` while `more` is true, and the decoded payload on the frame that closes
 * the sequence (WSM-FRG-030).
 */
export class Assembler {
  private parts: (string | ArrayBuffer)[] = [];
  private bytes = 0;

  /** True from the first fragment until the fragment without `more`. */
  get inProgress(): boolean {
    return this.parts.length > 0;
  }

  /**
   * Bytes accumulated so far.
   *
   * `maxPayloadBytes` is enforced against this value as fragments arrive, not after reassembly
   * (WSM-FRG-032), so an oversized payload is rejected before it is fully buffered.
   */
  get byteLength(): number {
    return this.bytes;
  }

  /** Drop the partial buffer. */
  reset(): void {
    this.parts = [];
    this.bytes = 0;
  }

  /**
   * Add one fragment frame; return `ABSENT` while more are expected, else the decoded payload.
   *
   * Throws `ProtocolError` when the fragments mix text and binary values, or when the codec cannot
   * decode the joined payload. The partial buffer is dropped in both cases.
   */
  feed(frame: Frame, codec: Codec): unknown {
    const { fragment } = frame;
    if (fragment === null || fragment === undefined) {
      throw new ProtocolError('Assembler.feed was given a frame carrying no fragment');
    }
    if (this.parts.length > 0 && typeof fragment !== typeof this.parts[0]) {
      this.reset();
      throw new ProtocolError('the fragments of one payload mix text and binary values');
    }
    this.parts.push(fragment);
    this.bytes += encodedLength(fragment);
    if (frame.more === true) return ABSENT;

    const { parts } = this;
    const joined = typeof parts[0] === 'string' ? parts.join('') : concatBuffers(parts as ArrayBuffer[]);
    this.reset();
    return codec.decodePayload(joined);
  }
}

function concatBuffers(buffers: ArrayBuffer[]): ArrayBuffer {
  const total = buffers.reduce((sum, buffer) => sum + buffer.byteLength, 0);
  const out = new Uint8Array(total);
  let offset = 0;
  buffers.forEach((buffer) => {
    out.set(new Uint8Array(buffer), offset);
    offset += buffer.byteLength;
  });
  return out.buffer;
}
