import { readCsvRows, normalizeHeaders, detectDelimiter } from './csv.mjs'
import { readNdjson, readJsonArray } from './json.mjs'

/**
 * Yields `{ record, extra }` where `extra` counts values beyond the header width
 * (only possible for CSV input).
 */
export async function * readRecords ({ file, format, delimiter, limit = Infinity, hasHeader = true }) {
  let count = 0

  if (format === 'csv' || format === 'tsv') {
    const separator = delimiter || (format === 'tsv' ? '\t' : await detectDelimiter(file))
    const rows = readCsvRows(file, { delimiter: separator })

    let headers = null
    if (hasHeader) {
      const first = await rows.next()
      if (first.done) throw new Error(`${file} is empty`)
      headers = normalizeHeaders(first.value)
    }

    for await (const row of rows) {
      if (count >= limit) return
      count++
      // Without a header the columns are named after their position.
      if (!headers) headers = normalizeHeaders(new Array(row.length).fill(''))
      const record = {}
      for (let i = 0; i < headers.length && i < row.length; i++) {
        record[headers[i]] = row[i]
      }
      yield { record, extra: Math.max(0, row.length - headers.length) }
    }
    return
  }

  const source = format === 'json' ? readJsonArray(file) : readNdjson(file)
  for await (const record of source) {
    if (count >= limit) return
    count++
    if (!record || typeof record !== 'object' || Array.isArray(record)) {
      throw new Error(`Record ${count} of ${file} is not a JSON object`)
    }
    yield { record, extra: 0 }
  }
}

export { detectDelimiter }
