import fs from 'node:fs/promises'
import { existsSync } from 'node:fs'
import path from 'node:path'
import { Database } from 'jexidb'
import { detectFormat } from './detect.mjs'
import { readRecords, detectDelimiter } from './records.mjs'
import { inferSchema, coerceRecord, SUPPORTED_FIELD_TYPES } from './infer.mjs'

export class ImportError extends Error {}

async function assertReadable (file) {
  try {
    const stat = await fs.stat(file)
    if (!stat.isFile()) throw new ImportError(`${file} is not a file`)
  } catch (error) {
    if (error instanceof ImportError) throw error
    throw new ImportError(`cannot read ${file}: ${error.code === 'ENOENT' ? 'file not found' : error.message}`)
  }
}

export function parseIndexList (value) {
  if (!value) return []
  const list = Array.isArray(value) ? value : [value]
  return list
    .flatMap(item => String(item).split(','))
    .map(item => item.trim())
    .filter(Boolean)
}

async function loadSchema (schemaPath) {
  let raw
  try {
    raw = await fs.readFile(schemaPath, 'utf8')
  } catch (error) {
    throw new ImportError(`cannot read schema ${schemaPath}: ${error.message}`)
  }

  let parsed
  try {
    parsed = JSON.parse(raw)
  } catch (error) {
    throw new ImportError(`schema ${schemaPath} is not valid JSON: ${error.message}`)
  }

  const fields = parsed && parsed.fields ? parsed.fields : parsed
  if (!fields || typeof fields !== 'object' || Array.isArray(fields)) {
    throw new ImportError(`schema ${schemaPath} must be an object of fieldName -> type`)
  }

  for (const [field, type] of Object.entries(fields)) {
    if (!SUPPORTED_FIELD_TYPES.includes(type)) {
      throw new ImportError(
        `schema ${schemaPath}: field "${field}" has unsupported type "${type}". Use one of: ${SUPPORTED_FIELD_TYPES.join(', ')}`
      )
    }
  }

  return {
    fields,
    indexes: parsed && parsed.indexes ? parsed.indexes : null,
    termMappingFields: parsed && parsed.termMappingFields ? parsed.termMappingFields : null
  }
}

/**
 * Inspects the input and resolves everything needed to import it: format,
 * delimiter, field types, indexes and term mapping fields.
 *
 * Nothing is written when `dryRun` is set, which is the recommended first step
 * because inferred types are a guess, not a contract.
 */
export async function convert (options) {
  const input = path.resolve(options.input)
  await assertReadable(input)

  const format = await detectFormat(input, options.format)
  const delimiter = format === 'csv' ? options.delimiter || (await detectDelimiter(input)) : undefined
  const limit = options.limit && options.limit > 0 ? Number(options.limit) : Infinity
  const coerceStrings = format === 'csv' || format === 'tsv'

  const warnings = []
  let fields
  let notes = {}
  let samples = []
  let scanned = null

  if (options.schema) {
    const schema = await loadSchema(options.schema)
    fields = schema.fields
    const hasIndexes = parseIndexList(options.indexes ?? options.index).length > 0
    const hasTermMapping = parseIndexList(options.termMappingFields ?? options.termMapping).length > 0
    if (schema.indexes && !hasIndexes) options.indexes = schema.indexes
    if (schema.termMappingFields && !hasTermMapping) {
      options.termMappingFields = schema.termMappingFields
    }
  } else {
    const inferred = await inferSchema(readRecords({ file: input, format, delimiter, limit }), {
      coerceStrings
    })
    if (inferred.recordCount === 0) throw new ImportError(`${input} contains no records`)
    fields = inferred.fields
    notes = inferred.notes
    samples = inferred.samples
    scanned = inferred.recordCount
    warnings.push(...inferred.warnings)
  }

  const requestedIndexes = options.indexes ?? options.index
  const indexes = parseIndexList(requestedIndexes).filter(field => {
    if (fields[field]) return true
    warnings.push(`index "${field}" ignored: no such field in the schema`)
    return false
  })

  const requestedTermMapping = options.termMappingFields ?? options.termMapping
  const termMappingFields = parseIndexList(requestedTermMapping).filter(field => {
    if (!fields[field]) {
      warnings.push(`term mapping field "${field}" ignored: no such field in the schema`)
      return false
    }
    return true
  })

  const report = {
    input,
    format,
    delimiter,
    fields,
    indexes,
    termMappingFields,
    warnings,
    notes,
    samples,
    scannedRecords: scanned,
    importedRecords: 0,
    output: null,
    schemaFile: null
  }

  if (options.dryRun) return report

  const output = path.resolve(options.output || defaultOutput(input))
  report.output = output

  if (existsSync(output) && !options.force) {
    throw new ImportError(`${output} already exists; pass --force to overwrite it`)
  }
  if (existsSync(output)) await fs.rm(output, { force: true })

  await fs.mkdir(path.dirname(output), { recursive: true })

  const db = new Database(output, {
    fields,
    indexes: indexes.length ? indexes : undefined,
    termMappingFields: termMappingFields.length ? termMappingFields : undefined
  })

  try {
    await db.init()

    const batchSize = Number(options.batchSize) > 0 ? Number(options.batchSize) : 1000
    let batch = []
    let inserted = 0

    const flush = async () => {
      if (!batch.length) return
      await db.insertBatch(batch)
      inserted += batch.length
      batch = []
      if (options.onProgress) options.onProgress(inserted, scanned)
    }

    for await (const { record } of readRecords({ file: input, format, delimiter, limit })) {
      batch.push(coerceRecord(record, fields))
      if (batch.length >= batchSize) await flush()
    }
    await flush()

    await db.save()
    report.importedRecords = inserted
  } catch (error) {
    try { await db.close() } catch {}
    if (report.importedRecords || error instanceof ImportError) throw error
    throw new ImportError(`import failed: ${error.message}`)
  }

  await db.close()

  // JexiDB requires `fields` on every Database instance, even when reopening an
  // existing file, so the resolved schema is saved next to the database.
  if (options.schemaFile !== false) {
    report.schemaFile = options.schemaFile || `${output.replace(/\.jdb$/i, '')}.schema.json`
    await writeSchemaFile(report.schemaFile, report)
  }

  return report
}

export function defaultOutput (input) {
  const base = input.replace(/\.(csv|tsv|ndjson|jsonl|json)(\.(gz|gzip))?$/i, '')
  return `${base}.jdb`
}

/** Writes the resolved schema so it can be reviewed, edited and reused. */
export async function writeSchemaFile (file, report) {
  const payload = { fields: report.fields }
  if (report.indexes.length) payload.indexes = report.indexes
  if (report.termMappingFields.length) payload.termMappingFields = report.termMappingFields
  await fs.mkdir(path.dirname(path.resolve(file)), { recursive: true })
  await fs.writeFile(file, JSON.stringify(payload, null, 2) + '\n', 'utf8')
}
