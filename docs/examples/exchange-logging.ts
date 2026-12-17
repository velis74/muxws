/**
 * One JSON line per finished stream, appended to a file, built on `peer.onExchange`.
 */

import { createWriteStream, type WriteStream } from 'node:fs';

import type { Exchange, ExchangeDict, ExchangeSideDict, ExchangeSideName, Peer } from 'muxws';

/** Longest payload written, in UTF-8 bytes of its JSON text; a longer one is written trimmed, as a string. */
export const TRIM_PAYLOAD_SIZE = 4096;

/** Masks the `password` key of a payload in place; `asDict` calls it with a copy, before trimming. */
export function withoutPassword(payload: unknown, _side: ExchangeSideName): void {
  if (payload !== null && typeof payload === 'object' && 'password' in payload) {
    (payload as Record<string, unknown>).password = '***';
  }
}

/** Masks the `cookie` header on both sides of `record`. */
export function withoutCookie(record: ExchangeDict): ExchangeDict {
  [record.request, record.response].forEach((side: ExchangeSideDict) => {
    if (side.headers && 'cookie' in side.headers) side.headers.cookie = '***';
  });
  return record;
}

/** An append-mode file whose write errors are reported instead of ending the process. */
export function openExchangeLog(path: string): WriteStream {
  return createWriteStream(path, { flags: 'a' }).on('error', (error: Error) => {
    console.error('exchange log write failed', error);
  });
}

/** Appends every finished stream of `peer` to `file` as one JSON line, redacted first. */
export function logExchanges(
  peer: Peer,
  file: WriteStream,
  redactPayload: ((payload: unknown, side: ExchangeSideName) => unknown) | null = withoutPassword,
  redact: ((record: ExchangeDict) => ExchangeDict) | null = withoutCookie,
): void {
  peer.onExchange((exchange: Exchange) => {
    const record = exchange.asDict({ trimPayloadSize: TRIM_PAYLOAD_SIZE, payload: redactPayload });
    file.write(`${JSON.stringify(redact ? redact(record) : record)}\n`);
  });
}
