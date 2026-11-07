import fs from 'fs'
import path from 'path'
import { Database } from '../src/Database.mjs'

/**
 * Regression tests for $or queries on term-mapped (array:string) indexed fields.
 *
 * Before the fix a term-mapped field inside $or / nested logical operators returned
 * 0 rows: preprocessQuery() was not recursive, shouldUseStreaming() sent every
 * top-level $or to the streaming path, matchesFieldCondition() compared stored term
 * IDs against raw strings and IndexManager.query() had no $or support at all.
 */

const RECORDS = [
  { id: 1, name: 'WARNER CHANNEL', nameTerms: ['warner', 'channel'], mediaType: 'live', category: 'movies' },
  { id: 2, name: 'Warner TV Serie HD DE', nameTerms: ['warner', 'tv', 'serie'], mediaType: 'live', category: 'music' },
  { id: 3, name: 'Warner TV Film DE', nameTerms: ['warner', 'tv', 'film'], mediaType: 'live', category: 'movies' },
  { id: 4, name: 'Warner Discovery', nameTerms: ['warner', 'discovery'], mediaType: 'live', category: 'movies' },
  { id: 5, name: 'Discovery Kids', nameTerms: ['discovery', 'kids'], mediaType: 'live', category: 'kids' },
  { id: 6, name: 'Other Channel', nameTerms: ['other', 'channel'], mediaType: 'vod', category: 'other' }
]

const CONFIGURATIONS = [
  { label: 'termMapping + permissive mode', termMapping: true, indexedQueryMode: 'permissive' },
  { label: 'termMapping + strict mode', termMapping: true, indexedQueryMode: 'strict' },
  { label: 'no termMapping + strict mode', termMapping: false, indexedQueryMode: 'strict' }
]

describe.each(CONFIGURATIONS)('$or on indexed fields ($label)', ({ termMapping, indexedQueryMode }) => {
  let db
  let testDbPath
  let relatedPaths

  beforeEach(async () => {
    const testId = `${Date.now()}-${Math.random().toString(36).substring(7)}`
    testDbPath = path.join(process.cwd(), `test-or-operator-${testId}.jdb`)
    relatedPaths = [
      testDbPath,
      testDbPath.replace('.jdb', '.idx.jdb'),
      testDbPath.replace('.jdb', '.terms.jdb')
    ]
    relatedPaths.forEach(file => {
      if (fs.existsSync(file)) fs.unlinkSync(file)
    })

    db = new Database(testDbPath, {
      clear: true,
      create: true,
      fields: {
        id: 'number',
        name: 'string',
        nameTerms: 'array:string',
        mediaType: 'string',
        category: 'string'
      },
      indexes: {
        nameTerms: 'array:string',
        mediaType: 'string',
        name: 'string'
      },
      termMapping,
      termMappingFields: termMapping ? ['nameTerms'] : undefined,
      indexedQueryMode,
      debugMode: false
    })

    await db.init()
    for (const record of RECORDS) {
      await db.insert(record)
    }
    await db.save()
  })

  afterEach(async () => {
    if (db && !db.destroyed) {
      try {
        await db.close()
      } catch (error) {
        // Ignore close errors during cleanup
      }
    }

    relatedPaths.forEach(file => {
      try {
        if (fs.existsSync(file)) fs.unlinkSync(file)
      } catch (error) {
        // Ignore cleanup errors
      }
    })
  })

  const ids = results => results.map(record => record.id).sort((a, b) => a - b)

  test('direct term query still works (control)', async () => {
    expect(ids(await db.find({ nameTerms: 'warner' }))).toEqual([1, 2, 3, 4])
  })

  test('$or with a single term branch matches the direct query', async () => {
    expect(ids(await db.find({ $or: [{ nameTerms: 'warner' }] }))).toEqual([1, 2, 3, 4])
  })

  test('$or with multiple term branches returns the union', async () => {
    expect(ids(await db.find({ $or: [{ nameTerms: 'warner' }, { nameTerms: 'discovery' }] })))
      .toEqual([1, 2, 3, 4, 5])
  })

  test('$or with $in on a term field returns the union', async () => {
    expect(ids(await db.find({ $or: [{ nameTerms: { $in: ['warner'] } }] }))).toEqual([1, 2, 3, 4])
  })

  test('$or mixing term and non-term branches returns the union', async () => {
    expect(ids(await db.find({ $or: [{ nameTerms: 'kids' }, { mediaType: 'vod' }] }))).toEqual([5, 6])
  })

  test('$or nested inside $and (meta-entry shape) applies both constraints', async () => {
    const criteria = {
      $and: [
        { mediaType: 'live' },
        { $or: [{ nameTerms: 'warner' }, { nameTerms: 'discovery' }] }
      ]
    }

    expect(ids(await db.find(criteria))).toEqual([1, 2, 3, 4, 5])
  })

  test('$or nested inside $and does not drop the $or constraint', async () => {
    const criteria = {
      $and: [
        { mediaType: 'vod' },
        { $or: [{ nameTerms: 'warner' }, { nameTerms: 'discovery' }] }
      ]
    }

    expect(await db.find(criteria)).toHaveLength(0)
  })

  // Strict mode rejects non-indexed fields, so this case only applies to permissive mode
  const nonIndexedFieldTest = indexedQueryMode === 'strict' ? test.skip : test

  nonIndexedFieldTest('$or nested inside $and with a non-indexed field is still filtered', async () => {
    const criteria = {
      $and: [
        { category: 'movies' },
        { $or: [{ nameTerms: 'warner' }, { nameTerms: 'discovery' }] }
      ]
    }

    expect(ids(await db.find(criteria))).toEqual([1, 3, 4])
  })

  test('$not on a term field still excludes matching records', async () => {
    expect(ids(await db.find({ $not: { nameTerms: 'warner' } }))).toEqual([5, 6])
  })

  test('$not excludes inside $and (meta-entry shape) still apply', async () => {
    const criteria = {
      $and: [
        { nameTerms: { $in: ['warner', 'kids'] } },
        { $not: { nameTerms: { $in: ['discovery'] } } }
      ]
    }

    expect(ids(await db.find(criteria))).toEqual([1, 2, 3])
  })

  test('count() agrees with find() for $or and nested $or', async () => {
    await expect(db.count({ $or: [{ nameTerms: 'warner' }, { nameTerms: 'discovery' }] })).resolves.toBe(5)
    await expect(db.count({ $or: [{ nameTerms: { $in: ['warner'] } }] })).resolves.toBe(4)
    await expect(db.count({
      $and: [
        { mediaType: 'live' },
        { $or: [{ nameTerms: 'warner' }, { nameTerms: 'discovery' }] }
      ]
    })).resolves.toBe(5)
  })

  test('findOne() honours $or on a term field', async () => {
    const record = await db.findOne({ $or: [{ nameTerms: 'kids' }] })
    expect(record).not.toBeNull()
    expect(record.id).toBe(5)
    expect(record.nameTerms).toContain('kids')
  })
})
