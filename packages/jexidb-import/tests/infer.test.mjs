import test from 'node:test'
import assert from 'node:assert/strict'
import { inferSchema, coerceRecord } from '../src/infer.mjs'

async function * records (list) {
  for (const record of list) yield { record, extra: 0 }
}

async function fieldsOf (list, coerceStrings = true) {
  const result = await inferSchema(records(list), { coerceStrings })
  return result
}

test('infers numbers only when every non-empty value is numeric', async () => {
  const { fields } = await fieldsOf([{ size: '10' }, { size: '20.5' }, { size: '' }])
  assert.equal(fields.size, 'number')

  const withText = await fieldsOf([{ size: '10' }, { size: 'unknown' }])
  assert.equal(withText.fields.size, 'string')
  assert.match(withText.warnings.join('\n'), /mixed types/)
})

test('keeps zero-padded and formatted values as strings', async () => {
  const { fields } = await fieldsOf([{ zip: '007' }, { zip: '010' }, { cpf: '12345-6' }])
  assert.equal(fields.zip, 'string')
  assert.equal(fields.cpf, 'string')
})

test('does not coerce JSON strings that merely look numeric', async () => {
  const { fields } = await fieldsOf([{ code: '12345', n: 1 }], false)
  assert.equal(fields.code, 'string')
  assert.equal(fields.n, 'number')
})

test('infers booleans, arrays and objects', async () => {
  const { fields } = await fieldsOf([
    { active: 'TRUE', tags: '["a","b"]', meta: { a: 1 } },
    { active: 'false', tags: '["c"]', meta: { b: 2 } }
  ])
  assert.equal(fields.active, 'boolean')
  assert.equal(fields.tags, 'array:string')
  assert.equal(fields.meta, 'object')
})

test('falls back to array when element types are mixed', async () => {
  const { fields, warnings } = await fieldsOf([{ list: '[1,"a"]' }])
  assert.equal(fields.list, 'array')
  assert.match(warnings.join('\n'), /array elements have mixed types/)
})

test('collapses all-empty columns to string and warns', async () => {
  const { fields, warnings } = await fieldsOf([{ empty: '' }, { empty: '' }])
  assert.equal(fields.empty, 'string')
  assert.match(warnings.join('\n'), /every value is empty/)
})

test('coerces values according to the schema and drops empty ones', () => {
  const record = coerceRecord(
    { id: 'abc', n: '42', flag: 'true', tags: '["x","y"]', blank: '', unknown: 'ignored' },
    { n: 'number', flag: 'boolean', tags: 'array:string', blank: 'string' }
  )
  assert.deepEqual(record, { id: 'abc', n: 42, flag: true, tags: ['x', 'y'] })
})

test('fails loudly when a value does not match the declared type', () => {
  assert.throws(() => coerceRecord({ n: 'abc' }, { n: 'number' }), /expects a number/)
  assert.throws(() => coerceRecord({ flag: 'yes' }, { flag: 'boolean' }), /expects a boolean/)
  assert.throws(() => coerceRecord({ tags: 'nope' }, { tags: 'array:string' }), /expects a JSON array/)
})
