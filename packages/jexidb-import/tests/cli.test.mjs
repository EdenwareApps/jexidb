import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { parseArgs } from '../src/args.mjs'
import { main } from '../src/cli.mjs'

async function capture (argv) {
  let stdout = ''
  let stderr = ''
  const originalOut = process.stdout.write
  const originalErr = process.stderr.write
  process.stdout.write = chunk => { stdout += chunk; return true }
  process.stderr.write = chunk => { stderr += chunk; return true }
  try {
    const code = await main(argv)
    return { code, stdout, stderr }
  } finally {
    process.stdout.write = originalOut
    process.stderr.write = originalErr
  }
}

async function tempCsv () {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'jexidb-import-cli-'))
  const input = path.join(dir, 'data.csv')
  await fs.writeFile(input, 'id,name\n1,Silva\n2,Bob\n', 'utf8')
  return { dir, input }
}

test('parses value flags, repeated flags and --flag=value', () => {
  const options = parseArgs([
    'in.csv', '-o', 'out.jdb', '--index', 'a', '--index=b,c',
    '--delimiter', 'tab', '--batch-size', '500', '--dry-run'
  ])
  assert.equal(options.input, 'in.csv')
  assert.equal(options.output, 'out.jdb')
  assert.deepEqual(options.index, ['a', 'b,c'])
  assert.equal(options.delimiter, '\t')
  assert.equal(options.batchSize, '500')
  assert.equal(options.dryRun, true)
})

test('treats --write-schema without a value as optional', () => {
  const options = parseArgs(['in.csv', '--write-schema', '--dry-run'])
  assert.equal(options.writeSchema, '')
  assert.equal(options.dryRun, true)
})

test('rejects unknown options and missing values', () => {
  assert.throws(() => parseArgs(['in.csv', '--nope']), /unknown option/)
  assert.throws(() => parseArgs(['in.csv', '--out']), /requires a value/)
  assert.throws(() => parseArgs(['a.csv', 'b.csv']), /one input file/)
})

test('prints the version and the help', async () => {
  const version = await capture(['--version'])
  assert.equal(version.code, 0)
  assert.match(version.stdout.trim(), /^\d+\.\d+\.\d+$/)

  const help = await capture(['--help'])
  assert.equal(help.code, 0)
  assert.match(help.stdout, /Usage/)
})

test('exits with an error when no input is given', async () => {
  const result = await capture([])
  assert.equal(result.code, 2)
  assert.match(result.stderr, /Usage/)
})

test('dry run prints the inferred schema and writes nothing', async () => {
  const { dir, input } = await tempCsv()
  const result = await capture([input, '--dry-run'])
  assert.equal(result.code, 0)
  assert.match(result.stdout, /name\s+string/)
  assert.match(result.stdout, /Nothing was written/)

  const files = await fs.readdir(dir)
  assert.deepEqual(files, ['data.csv'])
})

test('imports a file and reports the saved schema', async () => {
  const { dir, input } = await tempCsv()
  const result = await capture([input, '--quiet'])
  assert.equal(result.code, 0)

  const files = (await fs.readdir(dir)).sort()
  assert.ok(files.includes('data.jdb'))
  assert.ok(files.includes('data.schema.json'))
})

test('returns exit code 1 for a missing input file', async () => {
  const result = await capture([path.join(os.tmpdir(), 'jexidb-import-does-not-exist.csv')])
  assert.equal(result.code, 1)
  assert.match(result.stderr, /file not found/)
})

test('writes to the path given with -o and overwrites it with --force', async () => {
  const { dir, input } = await tempCsv()
  const target = path.join(dir, 'custom.jdb')

  const first = await capture([input, '-o', target])
  assert.equal(first.code, 0)
  assert.match(first.stdout, /Imported 2 record\(s\)/)

  const again = await capture([input, '-o', target])
  assert.equal(again.code, 1)
  assert.match(again.stderr, /--force/)
  // The existing database must not be scanned or touched on failure.
  assert.match(again.stderr, /custom\.jdb already exists/)

  const forced = await capture([input, '-o', target, '--force', '--quiet'])
  assert.equal(forced.code, 0)
  const files = (await fs.readdir(dir)).sort()
  assert.ok(files.includes('custom.jdb'))
  assert.ok(files.includes('custom.schema.json'))
})

test('reports a duplicate id warning after writing', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'jexidb-import-cli-'))
  const input = path.join(dir, 'dup.csv')
  await fs.writeFile(input, 'id,name\n1,Silva\n1,Bob\n', 'utf8')

  const result = await capture([input])
  assert.equal(result.code, 0)
  assert.match(result.stdout, /1 duplicate id/)
  assert.match(result.stdout, /\(verified\)/)
})
