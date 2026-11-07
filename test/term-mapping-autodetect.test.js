import fs from 'fs'
import path from 'path'
import { Database } from '../src/Database.mjs'

/**
 * Regression tests for term mapping auto-detection.
 *
 * prepareIndexConfiguration() normalizes `indexes: ['a', 'b']` into
 * `{ a: 'array:string', b: 'array:string' }`. It used to run *after*
 * getTermMappingFields(), so with an array of indexes and no explicit
 * termMappingFields the detection only saw the array positions ('0', '1') and
 * returned [], while the write path (which re-derives the list after
 * normalization) still stored term IDs. The database then reported
 * `termManager.termMappingFields === []` for fields that were term mapped.
 */

const FIELDS = {
  url: 'string',
  name: 'string',
  group: 'string',
  groups: 'array:string',
  nameTerms: 'array:string',
  groupTerms: 'array:string',
  freeArray: 'array:string'
}

let db
let testDbPath
let relatedPaths

function cleanup () {
  relatedPaths.forEach(file => {
    try {
      if (fs.existsSync(file)) fs.unlinkSync(file)
    } catch {
      // ignore
    }
  })
}

function createDb (options) {
  const testId = `${Date.now()}-${Math.random().toString(36).substring(7)}`
  testDbPath = path.join(process.cwd(), `test-term-autodetect-${testId}.jdb`)
  relatedPaths = [
    testDbPath,
    testDbPath.replace('.jdb', '.idx.jdb'),
    testDbPath.replace('.jdb', '.terms.jdb')
  ]
  cleanup()
  return new Database(testDbPath, { clear: true, create: true, fields: FIELDS, ...options })
}

const RECORD = {
  url: 'http://example.com/1',
  name: 'Test Channel',
  group: 'Test Group',
  groups: ['Test Group', 'Sports'],
  nameTerms: ['test', 'channel'],
  groupTerms: ['test', 'group'],
  freeArray: ['free']
}

const isTermIdArray = value => Array.isArray(value) && value.length > 0 && value.every(item => typeof item === 'number')

async function readRaw () {
  const [raw] = await db.find({}, { restoreTerms: false })
  return raw
}

afterEach(async () => {
  if (db) {
    await db.destroy().catch(() => {})
    db = null
  }
  cleanup()
})

describe('term mapping auto-detection', () => {
  test('detects array:string indexed fields when indexes is an array', async () => {
    db = createDb({ indexes: ['nameTerms', 'groupTerms', 'groups'] })
    await db.init()

    expect(db.termManager.termMappingFields.sort()).toEqual(['groupTerms', 'groups', 'nameTerms'])

    await db.insert({ ...RECORD })
    await db.save()
    const raw = await readRaw()

    for (const field of ['nameTerms', 'groupTerms', 'groups']) {
      expect(isTermIdArray(raw[field])).toBe(true)
    }
    expect(raw.freeArray).toEqual(['free'])
  })

  test('detects array:string indexed fields when indexes is an object', async () => {
    db = createDb({ indexes: { nameTerms: 'array:string', groups: 'array:string' } })
    await db.init()

    expect(db.termManager.termMappingFields.sort()).toEqual(['groups', 'nameTerms'])

    await db.insert({ ...RECORD })
    await db.save()
    const raw = await readRaw()

    expect(isTermIdArray(raw.nameTerms)).toBe(true)
    expect(isTermIdArray(raw.groups)).toBe(true)
    expect(raw.groupTerms).toEqual(['test', 'group'])
  })

  test('explicit termMappingFields wins over auto-detection with array indexes', async () => {
    db = createDb({ termMappingFields: ['nameTerms', 'groupTerms'], indexes: ['nameTerms', 'groupTerms', 'groups'] })
    await db.init()

    expect(db.termManager.termMappingFields.sort()).toEqual(['groupTerms', 'nameTerms'])

    await db.insert({ ...RECORD })
    await db.save()
    const raw = await readRaw()

    expect(isTermIdArray(raw.nameTerms)).toBe(true)
    expect(isTermIdArray(raw.groupTerms)).toBe(true)
    expect(raw.groups).toEqual(['Test Group', 'Sports'])
  })

  test('an empty termMappingFields disables term mapping', async () => {
    db = createDb({ termMappingFields: [], indexes: ['nameTerms', 'groups'] })
    await db.init()

    expect(db.termManager.termMappingFields).toEqual([])

    await db.insert({ ...RECORD })
    await db.save()
    const raw = await readRaw()

    expect(raw.nameTerms).toEqual(['test', 'channel'])
    expect(raw.groups).toEqual(['Test Group', 'Sports'])
  })

  test('auto-detected fields remain queryable by term', async () => {
    db = createDb({ indexes: ['nameTerms', 'groups'] })
    await db.init()

    await db.insert({ ...RECORD })
    await db.save()

    expect((await db.find({ nameTerms: 'test' })).length).toBe(1)
    expect((await db.find({ $or: [{ nameTerms: 'test' }] })).length).toBe(1)
  })
})
