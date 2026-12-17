/**
 * The send path: per-stream queues and a round-robin writer (§4.2).
 *
 * Mirrors `muxws/writer.py` line for line. This module implements WSM-FRG-017, WSM-FRG-018 and
 * WSM-FRG-019 together:
 *
 *   a stream holds at most one unsent fragment (WSM-FRG-018),
 *   fragments of one payload are contiguous on their own stream (WSM-FRG-017),
 *   the next frame to send is chosen round-robin across streams (WSM-FRG-019).
 *
 * As a result, a small frame on one stream is not delayed behind all fragments of a large payload on
 * another stream (WSM-INV-004); it waits for at most one fragment per other active stream. A single
 * FIFO of frames in this path would fix the order at enqueue time and prevent interleaving.
 */

import type { Codec } from './codec';
import { EncodedFrame, MAX_FRAME_BYTES, encodeFragments, frameOf } from './fragment';
import type { Frame } from './frames';

/**
 * The lane for connection-level frames (`ping`, `pong`, `goaway`), which have no stream. It takes
 * turns in the rotation like a stream lane.
 */
export const CONNECTION_LANE = 0;

/** A frame ready for the socket, its encoded message and its payload bytes (`encodeFragments`). */
export type Prepared = [Frame, string | ArrayBuffer, number | null];

/**
 * A frame on one lane could not be encoded.
 *
 * Encoding happens inside the writer. A codec error (for example an `ArrayBuffer` under JSON) is
 * wrapped in this class, with the lane, so the peer fails only that stream and the write loop keeps
 * running; an unwrapped error would stop the write loop while the peer still reports itself open.
 */
export class LaneEncodingError extends Error {
  readonly lane: number;

  /** The codec's original error, which the peer reports to the affected stream. */
  readonly cause: unknown;

  /**
   * True when the frame that failed is an `open` of which nothing has been sent. The remote has not
   * seen the stream id, so a `reset` for it would be above the remote's high-water mark, a
   * connection-level error (WSM-STM-003).
   */
  readonly unsentOpen: boolean;

  constructor(lane: number, cause: unknown, options: { unsentOpen?: boolean } = {}) {
    super(`could not encode a frame on lane ${lane}: ${describeCause(cause)}`);
    this.name = 'LaneEncodingError';
    this.lane = lane;
    this.cause = cause;
    this.unsentOpen = options.unsentOpen ?? false;
  }
}

function describeCause(cause: unknown): string {
  return cause instanceof Error ? cause.message : String(cause);
}

/**
 * The TypeScript equivalent of `asyncio.Event`.
 *
 * Latching, as in Python: after `set()`, `wait()` resolves immediately until `clear()`, so an
 * `enqueue` between two iterations of the write loop is not missed.
 */
class Gate {
  private signaled = false;

  private waiters: (() => void)[] = [];

  set(): void {
    this.signaled = true;
    const pending = this.waiters;
    this.waiters = [];
    pending.forEach((resume) => {
      resume();
    });
  }

  clear(): void {
    this.signaled = false;
  }

  wait(): Promise<void> {
    if (this.signaled) return Promise.resolve();
    return new Promise<void>((resume) => {
      this.waiters.push(resume);
    });
  }
}

/**
 * One stream's outbound frames: whole frames waiting, and at most one prepared fragment.
 *
 * Frames within a stream are sent in FIFO order, so fragments of one payload are contiguous on their
 * stream (WSM-FRG-017). The choice between streams is made by `Writer`, round-robin.
 */
export class StreamQueue {
  readonly streamId: number;

  private waiting: (Frame | EncodedFrame)[] = [];

  /** The single fragment already sliced and encoded and not yet passed to the socket (WSM-FRG-018). */
  private prepared: Prepared | null = null;

  /** The lazy remainder of the payload in flight, if this stream is mid-fragmentation. */
  private fragments: Iterator<Prepared> | null = null;

  /** Set when the last `prepare` threw while slicing the first fragment of an `open`. */
  failedUnsentOpen = false;

  constructor(streamId: number) {
    this.streamId = streamId;
  }

  /** The number of queued, unsent frames, of which at most one is prepared (WSM-FRG-018). */
  get depth(): number {
    return this.waiting.length + (this.prepared === null ? 0 : 1);
  }

  get hasWork(): boolean {
    return this.prepared !== null || this.waiting.length > 0 || this.fragments !== null;
  }

  /** 0 or 1: whether a prepared fragment is held (WSM-FRG-018). */
  get preparedDepth(): number {
    return this.prepared === null ? 0 : 1;
  }

  put(frame: Frame | EncodedFrame): void {
    this.waiting.push(frame);
  }

  /**
   * Slice the next fragment only. No-op while a prepared fragment is held.
   *
   * Called after the previous fragment has been passed to the socket. Slicing further fragments
   * ahead would violate WSM-FRG-018 (at most one unsent fragment per stream).
   */
  prepare(cap: number, codec: Codec): void {
    this.failedUnsentOpen = false;
    if (this.prepared !== null) return;

    if (this.fragments !== null) {
      const continued = this.fragments.next();
      if (continued.done !== true) {
        this.prepared = continued.value;
        return;
      }
      this.fragments = null;
    }

    const next = this.waiting.shift();
    if (next === undefined) return;
    this.fragments = encodeFragments(next, cap, codec);
    let started: IteratorResult<Prepared>;
    try {
      started = this.fragments.next();
    } catch (failure) {
      this.failedUnsentOpen = frameOf(next).type === 'open';
      throw failure;
    }
    this.prepared = started.done === true ? null : started.value;
  }

  /** Return and clear the prepared fragment and its encoding. The next one is sliced by `prepare`. */
  take(): Prepared | null {
    const prepared = this.prepared;
    this.prepared = null;
    return prepared;
  }

  discard(): void {
    this.waiting = [];
    this.prepared = null;
    this.fragments = null;
  }

  /** Drop every unsent frame except an `open` of which no fragment has been sliced. */
  discardExceptUnsentOpen(): void {
    const unsentOpen =
      this.prepared === null &&
      this.fragments === null &&
      this.waiting.length > 0 &&
      frameOf(this.waiting[0]).type === 'open'
        ? (this.waiting.shift() as Frame | EncodedFrame)
        : null;
    this.discard();
    if (unsentOpen !== null) this.waiting.push(unsentOpen);
  }
}

/** Chooses the next frame across streams round-robin, not by arrival order. */
export class Writer {
  private readonly codec: Codec;

  private readonly cap: number;

  private readonly queues = new Map<number, StreamQueue>();

  /**
   * The rotation order: lane ids are taken from the front and pushed to the back. A position index
   * into a list would skip or repeat lanes when lanes are added or removed.
   */
  private readonly order: number[] = [];

  private readonly wake = new Gate();

  /** Set while the write loop has sent every frame passed to `enqueue`; cleared by `enqueue`. */
  private readonly idle = new Gate();

  private stopped = false;

  constructor(codec: Codec, options: { maxFrameBytes?: number } = {}) {
    this.codec = codec;
    this.cap = options.maxFrameBytes ?? MAX_FRAME_BYTES;
    this.idle.set();
  }

  /** Every unsent frame across every lane. */
  get depth(): number {
    return [...this.queues.values()].reduce((total, queue) => total + queue.depth, 0);
  }

  get lanes(): number {
    return this.queues.size;
  }

  depthOf(streamId: number): number {
    return this.queues.get(streamId)?.depth ?? 0;
  }

  /** Whether the stream's lane holds a frame or fragment not yet handed to the socket. */
  hasWork(streamId: number): boolean {
    return this.queues.get(streamId)?.hasWork ?? false;
  }

  preparedDepthOf(streamId: number): number {
    return this.queues.get(streamId)?.preparedDepth ?? 0;
  }

  /**
   * Synchronous, so `open()` does not suspend between allocating a stream id and enqueuing. An
   * `EncodedFrame` is sent from its encoding, without encoding the frame again.
   */
  enqueue(frame: Frame | EncodedFrame): void {
    const lane = frameOf(frame).stream ?? CONNECTION_LANE;
    let queue = this.queues.get(lane);
    if (queue === undefined) {
      queue = new StreamQueue(lane);
      this.queues.set(lane, queue);
      this.order.push(lane);
    }
    queue.put(frame);
    this.idle.clear();
    this.wake.set();
  }

  /**
   * The next frame to put on the wire, waiting if there is nothing to send.
   *
   * Resolves `null` once `stop()` has been called, including while waiting.
   */
  async nextFrame(): Promise<Frame | null> {
    const prepared = await this.nextMessage();
    return prepared === null ? null : prepared[0];
  }

  /** The next frame to put on the wire and its encoded message; as `nextFrame`. */
  async nextMessage(): Promise<Prepared | null> {
    for (;;) {
      if (this.stopped) return null;
      const prepared = this.rotate();
      if (prepared !== null) return prepared;
      this.wake.clear();
      if (![...this.queues.values()].some((queue) => queue.hasWork)) {
        // The caller asks for the next frame only after the previous one was passed to the socket,
        // so no work here means every enqueued frame has been sent.
        this.idle.set();
        await this.wake.wait();
      }
      if (this.stopped) return null;
    }
  }

  /**
   * Resolves once every enqueued frame, including every fragment of a fragmented one, has been sent.
   *
   * Also resolves after `stop()` and `discardAll()`, which leave nothing to send.
   */
  waitIdle(): Promise<void> {
    return this.idle.wait();
  }

  /**
   * One full turn of the rotation, at most.
   *
   * Every lane is asked once before any lane is asked twice, so a stream sending a large payload
   * sends one fragment per turn.
   *
   * @internal - the peer uses `nextFrame`.
   */
  private rotate(): Prepared | null {
    const turns = this.order.length;
    for (let turn = 0; turn < turns; turn += 1) {
      const lane = this.order.shift() as number;
      this.order.push(lane);
      const queue = this.queues.get(lane);
      if (queue !== undefined) {
        const prepared = this.turnOne(lane, queue);
        if (prepared !== null) return prepared;
      }
    }
    return null;
  }

  /** Ask one lane for its next frame; a codec error discards the lane and throws `LaneEncodingError`. */
  private turnOne(lane: number, queue: StreamQueue): Prepared | null {
    this.prepareLane(lane, queue);
    const prepared = queue.take();
    if (prepared !== null) return prepared;
    if (!queue.hasWork) this.retire(lane);
    return null;
  }

  /** Slice the lane's next fragment; a codec error discards the lane and throws `LaneEncodingError`. */
  private prepareLane(lane: number, queue: StreamQueue): void {
    try {
      queue.prepare(this.cap, this.codec);
    } catch (failure) {
      if (failure instanceof LaneEncodingError) throw failure;
      const unsentOpen = queue.failedUnsentOpen;
      queue.discard();
      this.retire(lane);
      throw new LaneEncodingError(lane, failure, { unsentOpen });
    }
  }

  /** Remove an empty stream lane. No state is retained per closed stream (WSM-STM-001). */
  private retire(lane: number): void {
    if (lane === CONNECTION_LANE) return;
    this.queues.delete(lane);
    const at = this.order.indexOf(lane);
    if (at >= 0) this.order.splice(at, 1);
  }

  /**
   * Slice the stream's next fragment after its previous one has been passed to the socket.
   *
   * A codec error discards the lane and throws `LaneEncodingError`, as in the rotation.
   */
  advance(streamId: number | null | undefined): void {
    const lane = streamId ?? CONNECTION_LANE;
    const queue = this.queues.get(lane);
    if (queue === undefined) return;
    this.prepareLane(lane, queue);
    if (queue.hasWork) this.wake.set();
  }

  /**
   * Drop one stream's queued frames, for a reset of that stream (WSM-FRM-014).
   *
   * The remainder of a payload whose fragmentation has started is dropped; the `reset` that follows
   * ends the fragment sequence on the receiver. An `open` of which no fragment has been sliced is
   * kept: a `reset` for an id above the remote's high-water mark is a connection-level error
   * (WSM-STM-003).
   */
  discard(streamId: number): void {
    const queue = this.queues.get(streamId);
    if (queue === undefined) return;
    queue.discardExceptUnsentOpen();
    if (!queue.hasWork) this.retire(streamId);
  }

  /** Stop the writer. Every subsequent and pending `nextFrame` resolves `null`. */
  stop(): void {
    this.stopped = true;
    this.idle.set();
    this.wake.set();
  }

  /** Drop every lane on socket loss; nothing is kept for a later socket (WSM-RCN-042). */
  discardAll(): void {
    this.queues.forEach((queue) => {
      queue.discard();
    });
    this.queues.clear();
    this.order.length = 0;
    this.idle.set();
    this.wake.set();
  }
}
