import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { readCsvRows, normalizeHeaders, detectDelimiter } from '../src/csv.mjs'

async function tempFile (name, content, encoding = 'utf8') {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'jexidb-import-csv-'))
  const file = path.join(dir, name)
  await fs.writeFile(file, content, encoding)
  return file
}

async function collect (file, options) {
  const rows = []
  for await (const row of readCsvRows(file, options)) rows.push(row)
  return rows
}

test('parses quoted fields, escaped quotes and CRLF line endings', async () => {
  const file = await tempFile(
    'data.csv',
    'id,name,note\r\n1,"Silva, Ana","She said ""hi"""\r\n2,Bob,\r\n'
  )
  const rows = await collect(file)
  assert.deepEqual(rows, [
    ['id', 'name', 'note'],
    ['1', 'Silva, Ana', 'She said "hi"'],
    ['2', 'Bob', '']
  ])
})

test('does not turn blank lines into empty records', async () => {
  const crlf = await tempFile('crlf.csv', 'id,name\r\n1,a\r\n\r\n2,b\r\n')
  assert.deepEqual(await collect(crlf), [['id', 'name'], ['1', 'a'], ['2', 'b']])

  const lf = await tempFile('lf.csv', 'id,name\n1,a\n\n2,b\n\n')
  assert.deepEqual(await collect(lf), [['id', 'name'], ['1', 'a'], ['2', 'b']])

  const bomCrlf = await tempFile('bom-crlf.csv', '\uFEFFid,name\r\n1,a\r\n')
  assert.deepEqual(await collect(bomCrlf), [['id', 'name'], ['1', 'a']])
})

test('handles a BOM and a missing trailing newline', async () => {
  const file = await tempFile('data.csv', '\uFEFFa,b\n1,2')
  const rows = await collect(file)
  assert.deepEqual(rows, [['a', 'b'], ['1', '2']])
})

test('keeps newlines inside quoted fields', async () => {
  const file = await tempFile('data.csv', 'id,text\n1,"line one\nline two"\n')
  const rows = await collect(file)
  assert.deepEqual(rows, [['id', 'text'], ['1', 'line one\nline two']])
})

test('rejects an unterminated quoted field', async () => {
  const file = await tempFile('data.csv', 'id,text\n1,"open\n')
  await assert.rejects(async () => collect(file), /Unterminated quoted field/)
})

test('detects the delimiter from the first line, ignoring quoted separators', async () => {
  const semicolon = await tempFile('data.csv', '"a;b";c\rd;e\n')
  assert.equal(await detectDelimiter(semicolon), ';')

  const tabbed = await tempFile('data.tsv', 'a\tb\tc\n1\t2\t3\n')
  assert.equal(await detectDelimiter(tabbed), '\t')

  const piped = await tempFile('data.csv', '"a|b"|c|d\n')
  assert.equal(await detectDelimiter(piped), '|')
})

test('normalizes headers: trims, fills blanks and de-duplicates', async () => {
  assert.deepEqual(
    normalizeHeaders([' id ', 'name', 'name', '']),
    ['id', 'name', 'name_2', 'column_4']
  )
})
