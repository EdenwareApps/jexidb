import { openTextStream } from './stream.mjs'

const DELIMITER_CANDIDATES = [',', ';', '\t', '|']

function countOutsideQuotes (line, char) {
  let total = 0
  let inQuotes = false
  for (let i = 0; i < line.length; i++) {
    if (line[i] === '"') inQuotes = !inQuotes
    else if (!inQuotes && line[i] === char) total++
  }
  return total
}

export async function detectDelimiter (file) {
  const stream = openTextStream(file)
  let text = ''
  try {
    for await (const chunk of stream) {
      text += chunk
      if (text.includes('\n')) break
    }
  } finally {
    stream.destroy()
  }

  const firstLine = text.split(/\r?\n/, 1)[0] || ''
  let best = ','
  let bestCount = 0
  for (const candidate of DELIMITER_CANDIDATES) {
    const count = countOutsideQuotes(firstLine, candidate)
    if (count > bestCount) {
      best = candidate
      bestCount = count
    }
  }
  return best
}

/**
 * Streams a CSV/TSV file as arrays of fields. Handles quoted fields, escaped
 * quotes, CRLF, a leading BOM, gzip input and a missing trailing newline.
 */
export async function * readCsvRows (file, { delimiter = ',' } = {}) {
  const stream = openTextStream(file)
  let field = ''
  let row = []
  let inQuotes = false
  let atStart = true

  for await (const chunk of stream) {
    for (let i = 0; i < chunk.length; i++) {
      const char = chunk[i]

      if (atStart) {
        atStart = false
        if (char === '\uFEFF') continue
      }

      if (inQuotes) {
        if (char === '"') {
          if (chunk[i + 1] === '"') {
            field += '"'
            i++
          } else {
            inQuotes = false
          }
        } else {
          field += char
        }
        continue
      }

      if (char === '"' && field === '') {
        inQuotes = true
      } else if (char === delimiter) {
        row.push(field)
        field = ''
      } else if (char === '\n' || char === '\r') {
        const isCrLf = char === '\r' && chunk[i + 1] === '\n'
        if (isCrLf) i++

        row.push(field)
        field = ''
        // Blank lines (a trailing newline, a "\r\n" after "\n", an empty
        // separator line) must not become records full of empty values.
        if (!(row.length === 1 && row[0] === '')) yield row
        row = []
      } else {
        field += char
      }
    }
  }

  if (inQuotes) throw new Error(`Unterminated quoted field in ${file}`)
  row.push(field)
  if (!(row.length === 1 && row[0] === '')) yield row
}

/** Turns a header row into unique, trimmed field names. */
export function normalizeHeaders (header) {
  const seen = new Map()
  const names = header.map((raw, index) => {
    let name = String(raw).trim()
    if (name === '') name = `column_${index + 1}`
    const previous = seen.get(name)
    if (previous === undefined) {
      seen.set(name, 1)
      return name
    }
    seen.set(name, previous + 1)
    return `${name}_${previous + 1}`
  })
  return names
}
