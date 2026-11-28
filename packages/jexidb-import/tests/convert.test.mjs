import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs/promises'
import { existsSync } from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { Database } from 'jexidb'
import { convert, writeSchemaFile, ImportError } from '../src/convert.mjs'

async function tempDir () {
  return fs.mkdtemp(path.join(os.tmpdir(), 'jexidb-import-e2e-'))
}

const CSV = [
  'id,name,size,tags,active',
  '1,Silva,10,"[""a"",""b""]",true',
  '2,Bob,20,"[""c""]",false',
  '3,Ana,,,true',
  ''
].join('\n')

async function readAll (file) {
  const schema = JSON.parse(await fs.readFile(file.replace(/\.jdb$/i, '.schema.json'), 'utf8'))
  const db = new Database(file, { fields: schema.fields, indexes: schema.indexes })
  await db.init()
  const records = await db.find({})
  await db.close()
  return records
}

test('converts a CSV file end to end', async () => {
  const dir = await tempDir()
  const input = path.join(dir, 'people.csv')
  const output = path.join(dir, 'people.jdb')
  await fs.writeFile(input, CSV, 'utf8')

  const report = await convert({ input, output })
  assert.equal(report.format, 'csv')
  assert.equal(report.importedRecords, 3)
  assert.deepEqual(report.fields, {
    id: 'string',
    name: 'string',
    size: 'number',
    tags: 'array:string',
    active: 'boolean'
  })

  const records = await readAll(output)
  assert.equal(records.length, 3)
  const silva = records.find(record => record.name === 'Silva')
  assert.equal(silva.id, '1')
  assert.equal(silva.size, 10)
  assert.deepEqual(silva.tags, ['a', 'b'])
  assert.equal(silva.active, true)
  const ana = records.find(record => record.name === 'Ana')
  // JexiDB stores an absent value as null and returns null on read
  assert.equal(ana.size ?? undefined, undefined)
})

test('dry run reports the schema without writing the database', async () => {
  const dir = await tempDir()
  const input = path.join(dir, 'people.csv')
  await fs.writeFile(input, CSV, 'utf8')

  const report = await convert({ input, dryRun: true })
  assert.equal(report.scannedRecords, 3)
  assert.equal(report.importedRecords, 0)
  await assert.rejects(fs.stat(path.join(dir, 'people.jdb')), /ENOENT/)
})

test('refuses to overwrite an existing database without --force', async () => {
  const dir = await tempDir()
  const input = path.join(dir, 'people.csv')
  const output = path.join(dir, 'people.jdb')
  await fs.writeFile(input, CSV, 'utf8')

  await convert({ input, output })
  await assert.rejects(convert({ input, output }), /already exists/)
  const report = await convert({ input, output, force: true })
  assert.equal(report.importedRecords, 3)
})

test('honours an explicit schema file and its indexes', async () => {
  const dir = await tempDir()
  const input = path.join(dir, 'people.csv')
  const output = path.join(dir, 'people.jdb')
  const schemaPath = path.join(dir, 'schema.json')
  await fs.writeFile(input, CSV, 'utf8')
  await fs.writeFile(schemaPath, JSON.stringify({
    fields: { id: 'string', name: 'string', size: 'string', tags: 'array:string', active: 'boolean' },
    indexes: ['name']
  }), 'utf8')

  const report = await convert({ input, output, schema: schemaPath })
  assert.equal(report.fields.size, 'string')
  assert.deepEqual(report.indexes, ['name'])

  const records = await readAll(output)
  assert.equal(records.find(record => record.name === 'Silva').size, '10')
})

test('writes a reusable schema file', async () => {
  const dir = await tempDir()
  const input = path.join(dir, 'people.csv')
  const schemaPath = path.join(dir, 'people.schema.json')
  await fs.writeFile(input, CSV, 'utf8')

  const report = await convert({ input, dryRun: true, indexes: ['name'] })
  await writeSchemaFile(schemaPath, report)

  const saved = JSON.parse(await fs.readFile(schemaPath, 'utf8'))
  assert.equal(saved.fields.size, 'number')
  assert.deepEqual(saved.indexes, ['name'])
})

test('rejects an unsupported schema type', async () => {
  const dir = await tempDir()
  const input = path.join(dir, 'people.csv')
  const schemaPath = path.join(dir, 'schema.json')
  await fs.writeFile(input, CSV, 'utf8')
  await fs.writeFile(schemaPath, JSON.stringify({ fields: { size: 'integer' } }), 'utf8')

  await assert.rejects(convert({ input, dryRun: true, schema: schemaPath }), /unsupported type/)
})

test('imports NDJSON without coercing string values', async () => {
  const dir = await tempDir()
  const input = path.join(dir, 'people.ndjson')
  const output = path.join(dir, 'people.jdb')
  await fs.writeFile(input, [
    '{"id":"1","code":"007","size":10,"tags":["a"]}',
    '{"id":"2","code":"010","size":20}',
    ''
  ].join('\n'), 'utf8')

  const report = await convert({ input, output })
  assert.equal(report.format, 'ndjson')
  assert.equal(report.fields.code, 'string')

  const records = await readAll(output)
  assert.equal(records.find(record => record.id === '1').code, '007')
})

test('accepts the CLI-style index and termMapping option names', async () => {
  const dir = await tempDir()
  const input = path.join(dir, 'people.csv')
  const output = path.join(dir, 'people.jdb')
  await fs.writeFile(input, CSV, 'utf8')

  const report = await convert({ input, output, index: ['name'], termMapping: ['tags', 'missing'] })
  assert.deepEqual(report.indexes, ['name'])
  assert.deepEqual(report.termMappingFields, ['tags'])
  assert.match(report.warnings.join('\n'), /term mapping field "missing" ignored/)

  const saved = JSON.parse(await fs.readFile(path.join(dir, 'people.schema.json'), 'utf8'))
  assert.deepEqual(saved.indexes, ['name'])
  assert.deepEqual(saved.termMappingFields, ['tags'])
})

test('reports a missing input as an ImportError', async () => {
  const dir = await tempDir()
  await assert.rejects(convert({ input: path.join(dir, 'nope.csv'), dryRun: true }), ImportError)
})

test('overwrites cleanly with --force, discarding a stale index sidecar', async () => {
  const dir = await tempDir()
  const input = path.join(dir, 'people.csv')
  const output = path.join(dir, 'people.jdb')
  const indexFile = output.replace(/\.jdb$/i, '.idx.jdb')
  await fs.writeFile(input, CSV, 'utf8')

  await convert({ input, output })
  // Simulate a leftover sidecar from an earlier, different import.
  await fs.writeFile(indexFile, 'stale-index', 'utf8')

  const report = await convert({ input, output, force: true })
  assert.equal(report.importedRecords, 3)
  assert.equal(report.countedRecords, 3)

  const records = await readAll(output)
  assert.equal(records.length, 3)
})

test('warns about duplicate ids instead of failing silently', async () => {  const dir = await tempDir()
  const input = path.join(dir, 'people.csv')
  const output = path.join(dir, 'people.jdb')
  await fs.writeFile(
    input,
    ['id,name', '1,Ana', '1,Bob', '2,Cid', ''].join('\n'),
    'utf8'
  )

  const report = await convert({ input, output })
  assert.equal(report.importedRecords, 3)
  assert.match(report.warnings.join('\n'), /1 duplicate id/)
})

test('reports the scanned schema before writing the database', async () => {
  const dir = await tempDir()
  const input = path.join(dir, 'people.csv')
  const output = path.join(dir, 'people.jdb')
  await fs.writeFile(input, CSV, 'utf8')

  const seen = []
  await convert({
    input,
    output,
    onScanned: report => seen.push({ fields: report.fields, outputExists: existsSync(output) })
  })
  assert.equal(seen.length, 1)
  assert.equal(seen[0].fields.name, 'string')
  assert.equal(seen[0].outputExists, false)
})

test('imports a headerless CSV with positional column names', async () => {
  const dir = await tempDir()
  const input = path.join(dir, 'raw.csv')
  const output = path.join(dir, 'raw.jdb')
  await fs.writeFile(input, '1,Silva,10\n2,Bob,20\n', 'utf8')

  const report = await convert({ input, output, hasHeader: false })
  assert.equal(report.importedRecords, 2)
  assert.deepEqual(Object.keys(report.fields), ['column_1', 'column_2', 'column_3'])
  assert.deepEqual(Object.values(report.fields), ['number', 'string', 'number'])

  const records = await readAll(output)
  assert.equal(records.length, 2)
  assert.equal(records.find(record => record.column_2 === 'Bob').column_3, 20)
})
