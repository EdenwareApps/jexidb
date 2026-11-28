import { createReadStream } from 'node:fs'
import { createGunzip } from 'node:zlib'

/** Opens a text stream, transparently decompressing `.gz` inputs. */
export function openTextStream (file) {
  const lower = file.toLowerCase()
  const stream = lower.endsWith('.gz')
    ? createReadStream(file).pipe(createGunzip())
    : createReadStream(file)
  stream.setEncoding('utf8')
  return stream
}

/** Removes a trailing `.gz` so format detection sees the real extension. */
export function stripCompressionExtension (file) {
  return file.toLowerCase().endsWith('.gz') ? file.slice(0, -3) : file
}
