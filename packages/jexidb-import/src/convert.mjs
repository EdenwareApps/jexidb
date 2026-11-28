import fs from 'node:fs/promises'
import { existsSync } from 'node:fs'
import path from 'node:path'
import { detectFormat } from './detect.mjs'
import { readRecords, detectDelimiter } from './records.mjs'
import { inferSchema, coerceRecord, SUPPORTED_FIELD_TYPES } from './infer.mjs'

export class ImportError extends Error {}

let DatabaseConstructor = null

/**
 * Loaded lazily so `--dry-run` works before JexiDB is installed, and so a
 * missing peer dependency produces a readable message.
 */
async function loadDatabase () {
  if (DatabaseConstructor) return DatabaseConstructor
  try {
    ;({ Database: DatabaseConstructor } = await import('jexidb'))
  } catch {
    throw new ImportError(
      'the "jexidb" package is required to write the database; install it with "npm install jexidb"'
    )
  }
  return DatabaseConstructor
}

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

  const output = path.resolve(options.output || defaultOutput(input))
  const indexFile = output.replace(/\.jdb$/i, '.idx.jdb')

  // Checked before scanning so a one-million-row file is not read just to be
  // rejected at the end.
  if (!options.dryRun) {
    for (const target of [output, indexFile]) {
      if (existsSync(target) && !options.force) {
        throw new ImportError(
          `${target} already exists; pass --force to overwrite it, or -o to write somewhere else`
        )
      }
    }
  }

  const warnings = []
  const hasHeader = options.hasHeader !== false
  const readSource = limitOverride =>
    readRecords({
      file: input,
      format,
      delimiter,
      hasHeader,
      limit: limitOverride === undefined ? limit : limitOverride
    })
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
    const inferred = await inferSchema(readSource(), { coerceStrings })
    if (inferred.recordCount === 0) throw new ImportError(`${input} contains no records`)
    fields = inferred.fields
    notes = inferred.notes
    samples = inferred.samples
    scanned = inferred.recordCount
    warnings.push(...inferred.warnings)
  }

  // The samples must show what will be stored, not the raw source text.
  samples = samples.map(record => coerceRecord(record, fields))
  if (!samples.length) {
    for await (const { record } of readSource(1)) {
      samples = [coerceRecord(record, fields)]
      break
    }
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
    countedRecords: undefined,
    output: null,
    schemaFile: null
  }

  // Reported before anything is written, so the schema being used is visible
  // even in a non-dry run.
  if (options.onScanned) options.onScanned(report)

  if (options.dryRun) return report

  report.output = output

  for (const target of [output, indexFile]) {
    if (existsSync(target)) await fs.rm(target, { force: true })
  }

  await fs.mkdir(path.dirname(output), { recursive: true })

  const Database = await loadDatabase()

  const db = new Database(output, {
    fields,
    indexes: indexes.length ? indexes : undefined,
    termMappingFields: termMappingFields.length ? termMappingFields : undefined
  })

  const seenIds = new Set()
  let duplicateIds = 0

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

    for await (const { record } of readSource()) {
      const coerced = coerceRecord(record, fields)
      if (coerced.id !== undefined) {
        if (seenIds.has(coerced.id)) duplicateIds++
        else seenIds.add(coerced.id)
      }
      batch.push(coerced)
      if (batch.length >= batchSize) await flush()
    }
    await flush()

    await db.save()
    report.importedRecords = inserted
    report.countedRecords = await db.count()
  } catch (error) {
    try { await db.close() } catch {}
    if (report.importedRecords || error instanceof ImportError) throw error
    throw new ImportError(`import failed: ${error.message}`)
  }

  await db.close()

  if (duplicateIds > 0) {
    warnings.push(
      `${duplicateIds} duplicate id(s): JexiDB does not enforce unique ids, so all rows were ` +
      'imported and findOne({ id }) may return any of them'
    )
  }
  if (report.countedRecords !== undefined && report.countedRecords !== report.importedRecords) {
    warnings.push(
      `insertBatch reported ${report.importedRecords} record(s) but the database contains ` +
      `${report.countedRecords}; verify the import before using it`
    )
  }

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
