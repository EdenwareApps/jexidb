export const SUPPORTED_FIELD_TYPES = [
  'string',
  'number',
  'boolean',
  'array:string',
  'array:number',
  'array:boolean',
  'array',
  'object',
  'auto'
]

const NUMERIC = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/
const BOOLEAN = /^(true|false)$/i

function shapeOf (value, coerceStrings) {
  if (value === undefined || value === null) return 'empty'

  if (typeof value === 'string') {
    const text = value.trim()
    if (text === '') return 'empty'
    // JSON input is already typed: a JSON string stays a string even when it
    // looks numeric, otherwise zip codes and IDs silently change type.
    if (!coerceStrings) return 'string'
    if (NUMERIC.test(text)) return 'number'
    if (BOOLEAN.test(text)) return 'boolean'
    if (text.startsWith('[')) {
      try {
        if (Array.isArray(JSON.parse(text))) return 'array'
      } catch {}
    }
    return 'string'
  }

  if (typeof value === 'number') return Number.isFinite(value) ? 'number' : 'other'
  if (typeof value === 'boolean') return 'boolean'
  if (Array.isArray(value)) return 'array'
  if (typeof value === 'object') return 'object'
  return 'string'
}

function elementShape (array) {
  const shapes = new Set()
  for (const item of array) {
    if (typeof item === 'string') shapes.add('string')
    else if (typeof item === 'number') shapes.add('number')
    else if (typeof item === 'boolean') shapes.add('boolean')
    else if (item === null) continue
    else shapes.add('other')
  }
  if (shapes.size === 0) return 'string'
  if (shapes.size === 1) return [...shapes][0]
  return 'mixed'
}

class ColumnStats {
  constructor (name) {
    this.name = name
    this.total = 0
    this.counts = { empty: 0, number: 0, boolean: 0, array: 0, object: 0, string: 0, other: 0 }
    this.maxLength = 0
    this.arrayShapes = new Set()
    this.examples = []
  }

  observe (value, coerceStrings) {
    this.total++
    const shape = shapeOf(value, coerceStrings)
    this.counts[shape]++

    if (shape === 'string') {
      const text = String(value)
      if (text.length > this.maxLength) this.maxLength = text.length
      if (this.examples.length < 3 && this.examples[0] !== text) this.examples.push(text)
    } else if (shape === 'array') {
      let array = value
      if (typeof value === 'string') {
        try { array = JSON.parse(value) } catch { array = [] }
      }
      this.arrayShapes.add(elementShape(array))
    } else if (shape === 'other' || shape === 'object') {
      if (this.examples.length < 3 && !this.examples.includes(String(value))) {
        this.examples.push(String(value))
      }
    }
  }
}

function decide (column) {
  const { counts, total } = column
  if (total === 0) return { type: 'string', warning: 'column has no values' }

  const meaningful = total - counts.empty
  if (meaningful === 0) return { type: 'string', warning: 'every value is empty' }

  if (counts.number === meaningful) return { type: 'number' }
  if (counts.boolean === meaningful) return { type: 'boolean' }
  if (counts.object === meaningful) return { type: 'object' }

  if (counts.array === meaningful) {
    if (column.arrayShapes.size === 1) {
      const shape = [...column.arrayShapes][0]
      if (shape === 'string' || shape === 'number' || shape === 'boolean') {
        return { type: `array:${shape}` }
      }
    }
    return { type: 'array', warning: 'array elements have mixed types; consider array:string' }
  }

  if (counts.string === meaningful) return { type: 'string' }

  return {
    type: 'string',
    warning: `mixed types (${Object.entries(counts)
      .filter(([name, count]) => name !== 'empty' && count > 0)
      .map(([name, count]) => `${count} ${name}`)
      .join(', ')}); imported as string`
  }
}

/**
 * Infers a JexiDB `fields` map from the records. `coerceStrings` must be true
 * for CSV input (everything arrives as text) and false for JSON input, where
 * the producer already chose the types.
 */
export async function inferSchema (records, { coerceStrings }) {
  const columns = new Map()
  let recordCount = 0
  let extraValueCount = 0
  const samples = []

  for await (const { record, extra } of records) {
    recordCount++
    if (extra > 0) extraValueCount++
    if (samples.length < 5) samples.push(record)

    for (const [name, value] of Object.entries(record)) {
      let column = columns.get(name)
      if (!column) {
        column = new ColumnStats(name)
        columns.set(name, column)
      }
      column.observe(value, coerceStrings)
    }
  }

  const fields = {}
  const warnings = []
  const notes = {}

  for (const column of columns.values()) {
    let { type, warning } = decide(column)
    // JexiDB generates string ids and lookups compare them as-is, so a numeric
    // CSV id must not silently become a number.
    if (column.name === 'id' && type !== 'auto') {
      type = 'string'
      warning = null
    }
    fields[column.name] = type
    if (warning) warnings.push(`"${column.name}": ${warning}`)
    notes[column.name] = {
      type,
      values: column.total,
      empty: column.counts.empty,
      maxLength: column.maxLength
    }
  }

  if (extraValueCount > 0) {
    warnings.push(
      `${extraValueCount} row(s) had more values than the header has columns; the extra values were ignored`
    )
  }

  return { fields, notes, warnings, recordCount, samples }
}

function coerceValue (value, type, field) {
  if (value === undefined || value === null) return undefined
  if (typeof value === 'string' && value.trim() === '') return undefined

  switch (type) {
    case 'number': {
      if (typeof value === 'number') return value
      const parsed = Number(String(value).trim())
      if (!Number.isFinite(parsed)) {
        throw new Error(`field "${field}" expects a number but got "${value}"`)
      }
      return parsed
    }
    case 'boolean': {
      if (typeof value === 'boolean') return value
      const text = String(value).trim().toLowerCase()
      if (text === 'true') return true
      if (text === 'false') return false
      throw new Error(`field "${field}" expects a boolean but got "${value}"`)
    }
    case 'array':
    case 'array:string':
    case 'array:number':
    case 'array:boolean': {
      let array = value
      if (typeof value === 'string') {
        try {
          array = JSON.parse(value)
        } catch {
          throw new Error(`field "${field}" expects a JSON array but got "${value}"`)
        }
      }
      if (!Array.isArray(array)) {
        throw new Error(`field "${field}" expects an array but got ${typeof value}`)
      }
      const elementType = type.split(':')[1]
      if (elementType === 'string') return array.map(item => String(item))
      if (elementType === 'number') return array.map(item => Number(item))
      if (elementType === 'boolean') return array.map(item => Boolean(item))
      return array
    }
    case 'object': {
      if (typeof value === 'object') return value
      throw new Error(`field "${field}" expects an object but got "${value}"`)
    }
    default:
      return typeof value === 'string' ? value : String(value)
  }
}

/** Applies the schema to a raw record, dropping nothing but converting types. */
export function coerceRecord (record, fields) {
  const output = {}
  for (const [field, type] of Object.entries(fields)) {
    if (type === 'auto') continue
    const value = coerceValue(record[field], type, field)
    if (value !== undefined) output[field] = value
  }
  const hasId = record.id !== undefined && record.id !== null && record.id !== ''
  if (hasId && output.id === undefined) {
    output.id = typeof record.id === 'string' ? record.id : String(record.id)
  }
  return output
}
