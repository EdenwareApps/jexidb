import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import zlib from 'node:zlib'
import { promisify } from 'node:util'
import { readNdjson, readJsonArray } from '../src/json.mjs'
import { openTextStream } from '../src/stream.mjs'

const gzip = promisify(zlib.gzip)

async function tempFile (name, content) {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'jexidb-import-json-'))
  const file = path.join(dir, name)
  await fs.writeFile(file, content)
  return file
}

async function collect (source) {
  const out = []
  for await (const record of source) out.push(record)
  return out
}

test('reads NDJSON, ignoring blank lines and a trailing newline', async () => {
  const file = await tempFile('data.ndjson', '{"a":1}\n\n{"a":2}\n')
  assert.deepEqual(await collect(readNdjson(file)), [{ a: 1 }, { a: 2 }])
})

test('reads a pretty-printed JSON array of objects', async () => {
  const file = await tempFile('data.json', '[\n  { "a": 1, "text": "x]y" },\n  { "a": 2 }\n]\n')
  assert.deepEqual(await collect(readJsonArray(file)), [{ a: 1, text: 'x]y' }, { a: 2 }])
})

test('reads an empty JSON array', async () => {
  const file = await tempFile('data.json', '[]\n')
  assert.deepEqual(await collect(readJsonArray(file)), [])
})

test('reads nested objects and arrays inside a JSON array', async () => {
  const file = await tempFile('data.json', '[{"tags":["a","b"],"meta":{"x":1}}]')
  assert.deepEqual(await collect(readJsonArray(file)), [{ tags: ['a', 'b'], meta: { x: 1 } }])
})

test('rejects a JSON document that is not an array', async () => {
  const file = await tempFile('data.json', '{"a":1}')
  await assert.rejects(async () => collect(readJsonArray(file)), /array/i)
})

test('transparently decompresses gzip input', async () => {
  const file = await tempFile('data.ndjson.gz', await gzip('{"a":1}\n{"a":2}\n'))
  let text = ''
  for await (const chunk of openTextStream(file)) text += chunk
  assert.equal(text, '{"a":1}\n{"a":2}\n')
  assert.deepEqual(await collect(readNdjson(file)), [{ a: 1 }, { a: 2 }])
})
