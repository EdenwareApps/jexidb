# jexidb-import

Convert **CSV, TSV, NDJSON and JSON** files into a [JexiDB](https://github.com/EdenwareApps/jexidb) `.jdb` database.

It streams the input instead of loading it in memory, so it works on files much larger
than the RAM you have — the same reason JexiDB exists.

## Install

```bash
npm install --save-dev jexidb-import
```

`jexidb` is a peer dependency: it must be installed in the same project (npm 7+ does this
automatically).

## Quick start

```bash
# 1. Look at the types it inferred. Nothing is written.
jexidb-import channels.csv --dry-run

# 2. Save the schema so you can review and edit it.
jexidb-import channels.csv --write-schema channels.schema.json

# 3. Import.
jexidb-import channels.csv --schema channels.schema.json -o channels.jdb
```

Then reopen the database with the schema that was saved next to it:

```js
import { Database } from 'jexidb'
import { readFileSync } from 'node:fs'

const { fields, indexes, termMappingFields } = JSON.parse(
  readFileSync('./channels.schema.json', 'utf8')
)

const db = new Database('./channels.jdb', { fields, indexes, termMappingFields })
await db.init()
const news = await db.find({ group: 'News' })
await db.close()
```

> JexiDB requires `fields` on every `Database` instance, including when you only want to
> read an existing file. That is why the import also writes `<out>.schema.json`.

## Formats

| Extension | Format | Notes |
| --- | --- | --- |
| `.csv` | `csv` | delimiter auto-detected among `,` `;` tab `\|`; override with `--delimiter` |
| `.tsv` | `tsv` | tab by default |
| `.ndjson`, `.jsonl` | `ndjson` | one JSON object per line |
| `.json` | `json` | top-level array of objects |
| any of the above + `.gz` | same | decompressed on the fly |

Force a format with `--format csv` when the extension is missing or misleading.

A CSV without a header row must be declared with `--no-header`; the columns are then named
`column_1`, `column_2`, ... — rename them in the schema file if the names matter.

## Type inference rules

Inference is deliberately conservative, because a wrong type silently corrupts data:

- **Numbers** only when *every* non-empty value is a plain decimal (`10`, `-2`, `4.5`, `1e6`).
  `007`, `12345-6`, `R$ 10` and `10 kg` stay **strings**.
- **Booleans** only for `true` / `false` (case-insensitive).
- **Arrays** only from JSON arrays, or from CSV cells that contain a JSON array
  (`"[""a"",""b""]"` → `array:string`).
- **Mixed columns** fall back to `string` and produce a warning listing the counts.
- **`id` is always a string**: JexiDB ids are strings and lookups compare them as text.
- **JSON input is not re-typed**: a JSON string `"12345"` stays a string, because the
  producer already chose the type.
- Empty cells are omitted from the record (they come back as `null` on read).

Anything inferred is a guess, not a contract — which is why `--dry-run` exists and why the
resolved schema is saved as JSON. Edit that file and re-run with `--schema` whenever the
guess is wrong.

## Options

```
-o, --out <file>        output .jdb file (default: input name with .jdb)
-f, --format <format>   csv | tsv | ndjson | json
    --delimiter <char>  CSV delimiter, or "tab", "semicolon", "pipe"
    --schema <file>     JSON schema to use instead of inferring (field -> type)
    --write-schema [f]  save the resolved schema as JSON and exit
    --index <field>     index a field; repeatable or comma-separated
    --term-mapping <f>  enable term mapping for a field; repeatable or comma-separated
    --batch-size <n>    records per write batch (default: 1000)
    --limit <n>         import at most n records
    --no-header         CSV/TSV has no header row (columns become column_1, column_2, ...)
    --dry-run           scan and report the schema without writing anything
    --force             overwrite the output file (and its .idx.jdb index) if it exists
    --no-schema-file    do not write <out>.schema.json
    --json              print the report as JSON (for scripts)
-q, --quiet             suppress progress output
-h, --help              show the help
-v, --version           print the version
```

Valid types for `--schema`: `string`, `number`, `boolean`, `array:string`, `array:number`,
`array:boolean`, `array`, `object`, `auto`.

## Reading the output

```
Input:    channels.csv (csv, delimiter ",")
Scanned:  8421 record(s)

Field   Type          Values  Empty
------  ------------  ------  -----
id      string        8421    0
name    string        8421    0
tags    array:string  8421    1287
```

- **Scanned** is how many records were read to infer the types.
- **Values** / **Empty** are counts, so a column that is almost always empty is obvious.
- The schema and the first record are printed **before** the database is written.
- `Warnings` explain mixed columns, ignored indexes and duplicate ids.
- The last line says `Imported N record(s) ... (verified)` — *verified* means the number
  reported by the writer matches a fresh `count()` on the written database.

`--dry-run` needs no `jexidb` installed, so it is safe to run before adding dependencies.

## Schema file

```json
{
  "fields": {
    "id": "string",
    "name": "string",
    "size": "number",
    "tags": "array:string"
  },
  "indexes": ["name"],
  "termMappingFields": ["tags"]
}
```

`indexes` and `termMappingFields` are optional. Index the fields you filter on: queries on a
non-indexed field scan the whole file.

## Programmatic use

```js
import { convert } from 'jexidb-import'

const report = await convert({
  input: './channels.csv',
  output: './channels.jdb',
  index: ['name'],
  termMapping: ['tags']
})

console.log(report.fields, report.importedRecords, report.warnings)
```

Pass `dryRun: true` to get the report without writing anything, or `schema: './schema.json'`
to skip inference. The resolved schema is written next to the database unless you pass
`schemaFile: false`. `onScanned(report)` is called before the database is written, and
`onProgress(inserted, scanned)` during the write.

### Caveats worth knowing

- **Duplicate `id`s are imported, not rejected.** JexiDB does not enforce unique ids, so a
  source with repeated ids keeps every row and `findOne({ id })` returns whichever comes
  first. The import warns with the count.
- **`--force` replaces the database and its `.idx.jdb` index.** A leftover index would
  otherwise describe records that no longer exist.

## Migration from another database

Export to CSV or NDJSON and import it with this tool. Recipes for SQLite, PostgreSQL,
MySQL, MongoDB, NeDB and Lowdb are in the
[migration guide](../../docs/MIGRATION.md).

## Not supported on purpose

- **SQL dumps.** Every engine has its own dialect, quoting rules and `` ` ``/`"`/`[]`
  identifier styles, and a half-understood `INSERT` statement produces a database that
  *looks* imported. Export to CSV instead: it is the lowest common denominator and every
  engine can produce it.
- **Schema inference as a contract.** If the data matters, review the schema.

## License

MIT
