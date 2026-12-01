import { crc32 } from "node:zlib"

const encoder = new TextEncoder()

/**
 * Encode one binary AWS EventStream frame with string headers, as Kiro sends it.
 *
 * Layout: total length, headers length, prelude CRC, headers, payload, message CRC; lengths and CRCs are big-endian.
 */
export function eventStreamFrame(headers: Record<string, string>, payload: string) {
  const headerBytes = Object.entries(headers).flatMap(([name, value]) => {
    const nameBytes = encoder.encode(name)
    const valueBytes = encoder.encode(value)
    return [nameBytes.length, ...nameBytes, 7, valueBytes.length >> 8, valueBytes.length & 0xff, ...valueBytes]
  })
  const payloadBytes = encoder.encode(payload)
  const total = 12 + headerBytes.length + payloadBytes.length + 4
  const frame = new Uint8Array(total)
  const view = new DataView(frame.buffer)
  view.setUint32(0, total)
  view.setUint32(4, headerBytes.length)
  view.setUint32(8, crc32(frame.subarray(0, 8)))
  frame.set(headerBytes, 12)
  frame.set(payloadBytes, 12 + headerBytes.length)
  view.setUint32(total - 4, crc32(frame.subarray(0, total - 4)))
  return frame
}

/** A normal Kiro event frame carrying `payload`. */
export function kiroEventFrame(eventType: string, payload: object) {
  const headers = { ":event-type": eventType, ":content-type": "application/json", ":message-type": "event" }
  return eventStreamFrame(headers, JSON.stringify(payload))
}

/** A Kiro exception frame of `exceptionType` carrying `payload`. */
export function kiroExceptionFrame(exceptionType: string, payload: object) {
  const headers = { ":exception-type": exceptionType, ":content-type": "application/json", ":message-type": "exception" }
  return eventStreamFrame(headers, JSON.stringify(payload))
}

export function concatFrames(...frames: Uint8Array[]) {
  const out = new Uint8Array(frames.reduce((sum, frame) => sum + frame.length, 0))
  let offset = 0
  for (const frame of frames) {
    out.set(frame, offset)
    offset += frame.length
  }
  return out
}

export function byteStream(...chunks: Uint8Array[]) {
  return new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) controller.enqueue(chunk)
      controller.close()
    },
  })
}
