import { openTextStream, stripCompressionExtension } from './stream.mjs'

export const FORMATS = ['csv', 'tsv', 'ndjson', 'json']

const BY_EXTENSION = {
  '.csv': 'csv',
  '.tsv': 'tsv',
  '.ndjson': 'ndjson',
  '.jsonl': 'ndjson',
  '.json': 'json'
}

async function sniffContent (file) {
  const stream = openTextStream(file)
  let text = ''
  try {
    for await (const chunk of stream) {
      text += chunk
      const trimmed = text.trimStart()
      if (trimmed.length > 0) break
    }
  } finally {
    stream.destroy()
  }

  const first = text.replace(/^\uFEFF/, '').trimStart()[0]
  if (first === '[') return 'json'
  if (first === '{') return 'ndjson'
  return 'csv'
}

export async function detectFormat (file, explicit) {
  if (explicit) {
    if (!FORMATS.includes(explicit)) {
      throw new Error(`Unknown format "${explicit}". Use one of: ${FORMATS.join(', ')}`)
    }
    return explicit
  }

  const lower = stripCompressionExtension(file).toLowerCase()
  const dot = lower.lastIndexOf('.')
  if (dot !== -1) {
    const format = BY_EXTENSION[lower.slice(dot)]
    if (format) return format
  }

  return sniffContent(file)
}
