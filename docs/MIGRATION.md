# Migrating Data to JexiDB

JexiDB is an embedded, pure-JS database. Moving data into it is mostly a matter of
exporting **rows as text** and inserting them with the right schema, because JexiDB needs to
know the type of every field up front.

There are two ways to do that:

- **Automatic** — export to CSV or NDJSON and use the
  [`jexidb-import`](../packages/jexidb-import/README.md) CLI.
- **Manual** — write a small script that reads from the source and calls `insertBatch()`.

Both end at the same place. This guide covers the recipes and the traps.

## The rules that break naive migrations

1. **`fields` is mandatory.** Every `Database` instance needs it, *including* when opening an
   existing file. Keep the schema somewhere in your project (a JSON file, a module) and reuse
   it — a `.jdb` file does not carry a schema you can read back.
2. **Unknown fields are silently dropped.** Only keys declared in `fields` are persisted, plus
   `id`. A typo or a forgotten column disappears without any error.
3. **`save()` is explicit.** Inserts are written when you call `save()` (or when an insert
   session with `enableAutoSave` commits). Forgetting it loses everything.

Two more that only show up mid-migration:

- **`id`s are not unique by contract.** JexiDB keeps whatever `id` you give; duplicate ids
  from the source database survive and make `findOne({ id })` ambiguous. `jexidb-import`
  warns with the count — decide whether to keep or regenerate them.
- **The `.idx.jdb` sidecar belongs to the database.** Replacing a `.jdb` without replacing
  its index leaves an index that points at records that no longer exist. `--force` handles
  both files.

If your data matters, verify it after importing (see [Verifying the import](#verifying-the-import)).

## Fast path: export to CSV or NDJSON

JexiDB does not read SQL dumps or another engine's binary format. Export to text, then import.

```bash
npm install --save-dev jexidb-import

# 1. See what types would be inferred. Nothing is written.
npx jexidb-import data.csv --dry-run

# 2. Freeze the schema, review it, fix what inference guessed wrong.
npx jexidb-import data.csv --write-schema data.schema.json

# 3. Import.
npx jexidb-import data.csv --schema data.schema.json --index email -o data.jdb
```

The import also writes `data.schema.json` next to the database. Reuse it in your application:

```javascript
import { Database } from 'jexidb'
import { readFileSync } from 'node:fs'

const { fields, indexes, termMappingFields } = JSON.parse(readFileSync('./data.schema.json', 'utf8'))

const db = new Database('./data.jdb', { fields, indexes, termMappingFields })
await db.init()
```

**NDJSON is already the right shape.** If a source can export one JSON object per line
(`.jsonl`/`.ndjson`), you do not need a schema at all: JSON values are imported with their own
types, so only `id`, empty values and unknown keys need attention.

### Exporting from SQLite

```bash
sqlite3 data.db -header -csv "SELECT * FROM users" > users.csv
```

With Node 22+ you can skip the CLI:

```javascript
import { DatabaseSync } from 'node:sqlite'
import fs from 'node:fs'

const source = new DatabaseSync('data.db')
const rows = source.prepare('SELECT * FROM users').all()
fs.writeFileSync('users.ndjson', rows.map(row => JSON.stringify(row)).join('\n') + '\n')
source.close()
```

### Exporting from PostgreSQL

```bash
psql -c "\copy users TO 'users.csv' WITH (FORMAT csv, HEADER)"
psql -c "\copy users TO 'users.ndjson'"        # or JSON lines, one object per row
```

PostgreSQL exports `timestamp` and `numeric` as text; decide their JexiDB type explicitly in the
schema (`number` only if the text is a plain decimal, otherwise `string`).

### Exporting from MySQL / MariaDB

```bash
mysql -e "SELECT * FROM users" --batch --raw > users.tsv        # tab-separated with header
mysql -e "SELECT * FROM users" --batch --raw --skip-column-names # no header
```

`--batch` escapes tabs/newlines as `\t`/`\n` sequences, which JexiDB will store literally.
Prefer `SELECT ... INTO OUTFILE` with `FIELDS TERMINATED BY ',' ENCLOSED BY '"'`, or a small
script, if your data contains tabs.

### Exporting from MongoDB

```bash
mongoexport --collection=users --type=csv --fields=id,name,email --out=users.csv
mongoexport --collection=users --out=users.ndjson
```

CSV export requires an explicit field list and flattens nested documents. Export JSON when your
documents are nested, and declare the nested parts as `object`.

### Exporting from Lowdb / NeDB

Both already store JSON:

```javascript
// Lowdb
const data = JSON.parse(fs.readFileSync('db.json', 'utf8'))
fs.writeFileSync('data.ndjson', data.users.map(row => JSON.stringify(row)).join('\n') + '\n')

// NeDB (.db is one JSON document per line already)
fs.copyFileSync('users.db', 'users.ndjson')
```

## API translation

| NeDB / Lowdb | JexiDB |
| --- | --- |
| `new Datastore({ filename })` | `new Database(file, { fields })` then `await db.init()` |
| `db.insert(doc, cb)` | `await db.insert(doc)` |
| `db.insert(array)` | `await db.insertBatch(array)` |
| `db.find(query, cb)` | `await db.find(query)` |
| `db.findOne(query, cb)` | `await db.findOne(query)` |
| `db.update(query, { $set }, cb)` | `await db.update(query, changes)` |
| `db.remove(query, cb)` | `await db.delete(query)` |
| `db.count(query, cb)` | `await db.count(query)` |
| `db.loadDatabase()` | `await db.init()` |
| `await db.write()` (Lowdb) | `await db.save()` |
| `db.persistence.compactDatafile()` | `await db.save()` |

Other differences worth knowing:

- **No dotted paths.** `{'profile.city': 'X'}` is not a supported query; nest the value or
  promote the field to the top level.
- **No `$set`/`$inc` operators.** `update()` takes the fields to change.
- **`id` is a string** by default (`Date.now().toString(36) + random`). Supply your own `id`
  when the source has stable keys, and keep it a string so lookups behave the same.
- **`count()`, `find()` and `iterate()` do not require loading everything**, but memory still
  grows with the number of *indexed* fields, not with the file size.

## Type mapping

| Source type | JexiDB type | Note |
| --- | --- | --- |
| `INTEGER`, `BIGINT`, `REAL`, `NUMERIC` | `number` | `BIGINT` beyond 2^53 loses precision; use `string` |
| `DECIMAL` used as money | `string` | avoids float rounding |
| `TEXT`, `VARCHAR`, `UUID`, `DATE`, `TIMESTAMP` | `string` | dates stay ISO strings |
| `BOOLEAN` | `boolean` | SQLite's `0`/`1` becomes `number`; convert it |
| `JSON` array | `array:string` / `array:number` | `array` alone is legacy |
| nested object / `JSON` object | `object` | queried as a whole, not by path |
| nullable column | same type | `null`/empty values are simply absent |

## Indexes and term mapping

- **Declare an index for every field you filter on.** A query on a non-indexed field reads the
  whole file. Indexing everything is the other extreme: indexes live in memory, so index only
  what you query.
- **`array:string` fields are the term-mapping candidate.** Term mapping replaces repeated
  strings with numeric ids inside the file, which shrinks storage for tag-like data. JexiDB
  auto-detects it for indexed `array:string` fields; `termMappingFields` forces it explicitly.
- **Imported ids do not get regenerated.** If the source has no `id`, JexiDB creates one per
  record.

## Verifying the import

Never trust an import you have not counted. A minimal check:

```javascript
import { Database } from 'jexidb'
import { readFileSync } from 'node:fs'

const { fields, indexes } = JSON.parse(readFileSync('./data.schema.json', 'utf8'))
const db = new Database('./data.jdb', { fields, indexes })
await db.init()

console.log('source rows :', 120000)
console.log('imported    :', await db.count())
console.log('sample      :', await db.findOne({ email: 'someone@example.com' }))
await db.close()
```

Checklist:

1. **Row count** matches the source (or matches it minus filtered rows).
2. **Spot-check 3–5 records** against the source, including one with empty fields and one with
   non-ASCII text.
3. **Types are right**: a numeric `id` or a zero-padded code is the classic silent corruption.
4. **Queries you actually use** return what you expect — that is what proves the indexes cover
   your filters.
5. **`dist` vs `src`**: if you use the CommonJS bundle, test the import against it too.

## Performance notes

- Use `insertBatch()` (or `beginInsertSession({ batchSize })`) instead of one `insert()` per
  row; the CLI batches 1000 records by default.
- **Create indexes before the import**, not after: building an index over an existing large file
  costs more than maintaining it while inserting.
- Call `save()` once at the end of a batch run, not after every record.
- Term mapping reduces file size the most on `array:string` fields with a small vocabulary
  (categories, tags, groups) — exactly the metadata that IPTV-style datasets repeat heavily.
- Measure with your own data. The benchmark tables in the main README are indicative, not a
  promise about your workload.
