import readline from 'node:readline'
import { openTextStream } from './stream.mjs'

/** Streams newline-delimited JSON records. */
export async function * readNdjson (file) {
  const rl = readline.createInterface({ input: openTextStream(file), crlfDelay: Infinity })
  let lineNumber = 0
  try {
    for await (const line of rl) {
      lineNumber++
      const trimmed = line.trim()
      if (trimmed === '') continue
      try {
        yield JSON.parse(trimmed)
      } catch (error) {
        throw new Error(`Invalid JSON on line ${lineNumber} of ${file}: ${error.message}`)
      }
    }
  } finally {
    rl.close()
  }
}

/**
 * Streams the elements of a top-level JSON array without loading the file into
 * memory. Non-object elements are rejected: JexiDB records are objects.
 */
export async function * readJsonArray (file) {
  const stream = openTextStream(file)
  let depth = 0
  let inString = false
  let escaped = false
  let started = false
  let closed = false
  let buffer = ''
  let elementCount = 0

  for await (const chunk of stream) {
    for (let i = 0; i < chunk.length; i++) {
      const char = chunk[i]

      if (!started) {
        if (char === '[') {
          started = true
          continue
        }
        if (char === '\uFEFF' || /\s/.test(char)) continue
        throw new Error(`Expected a JSON array in ${file}`)
      }

      if (closed) {
        if (/\s/.test(char)) continue
        throw new Error(`Unexpected content after the JSON array in ${file}`)
      }

      if (inString) {
        buffer += char
        if (escaped) escaped = false
        else if (char === '\\') escaped = true
        else if (char === '"') inString = false
        continue
      }

      if (char === '"') {
        inString = true
        buffer += char
        continue
      }

      if (char === '{' || char === '[') {
        depth++
        buffer += char
        continue
      }

      if (char === '}' || char === ']') {
        if (char === ']' && depth === 0) {
          closed = true
          continue
        }
        depth--
        buffer += char
        if (depth === 0 && buffer.startsWith('{')) {
          elementCount++
          try {
            yield JSON.parse(buffer)
          } catch (error) {
            throw new Error(`Invalid JSON in element ${elementCount} of ${file}: ${error.message}`)
          }
          buffer = ''
        }
        continue
      }

      if (depth > 0) {
        buffer += char
      } else if (!/[\s,]/.test(char)) {
        throw new Error(`Element ${elementCount + 1} of ${file} is not a JSON object`)
      }
    }
  }

  if (!started) throw new Error(`Expected a JSON array in ${file}`)
  if (inString) throw new Error(`Unterminated string in ${file}`)
  if (depth !== 0) throw new Error(`Unterminated JSON value in ${file}`)
}
