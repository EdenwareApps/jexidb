const VALUE_FLAGS = new Map([
  ['--out', 'output'],
  ['-o', 'output'],
  ['--format', 'format'],
  ['-f', 'format'],
  ['--delimiter', 'delimiter'],
  ['--schema', 'schema'],
  ['--write-schema', 'writeSchema'],
  ['--index', 'index'],
  ['-i', 'index'],
  ['--term-mapping', 'termMapping'],
  ['--batch-size', 'batchSize'],
  ['--limit', 'limit']
])

const BOOLEAN_FLAGS = new Map([
  ['--no-header', 'noHeader'],
  ['--dry-run', 'dryRun'],
  ['--force', 'force'],
  ['--no-schema-file', 'noSchemaFile'],
  ['--json', 'json'],
  ['--quiet', 'quiet'],
  ['-q', 'quiet'],
  ['--help', 'help'],
  ['-h', 'help'],
  ['--version', 'version'],
  ['-v', 'version']
])

function normalizeDelimiter (value) {
  if (value === '\\t' || value.toLowerCase() === 'tab') return '\t'
  if (value.toLowerCase() === 'semicolon') return ';'
  if (value.toLowerCase() === 'pipe') return '|'
  return value
}

export function parseArgs (argv) {
  const options = { index: [], termMapping: [] }
  const positional = []

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]

    if (arg === '--') {
      positional.push(...argv.slice(i + 1))
      break
    }

    const eq = arg.indexOf('=')
    const flag = eq === -1 ? arg : arg.slice(0, eq)
    const inlineValue = eq === -1 ? undefined : arg.slice(eq + 1)

    if (BOOLEAN_FLAGS.has(flag)) {
      options[BOOLEAN_FLAGS.get(flag)] = true
      continue
    }

    const key = VALUE_FLAGS.get(flag)
    if (key) {
      let value = inlineValue
      if (value === undefined) {
        const next = argv[i + 1]
        if (key === 'writeSchema') {
          // --write-schema takes an optional path
          if (next !== undefined && !next.startsWith('-')) value = argv[++i]
        } else {
          value = argv[++i]
        }
      }
      if (key !== 'writeSchema' && value === undefined) throw new Error(`${flag} requires a value`)
      if (key === 'index') options.index.push(value)
      else if (key === 'termMapping') options.termMapping.push(value)
      else if (key === 'delimiter') options.delimiter = normalizeDelimiter(value)
      else if (key === 'writeSchema') options.writeSchema = value === undefined ? '' : value
      else options[key] = value
      continue
    }

    if (arg.startsWith('-') && arg !== '-') {
      throw new Error(`unknown option "${arg}". Run jexidb-import --help`)
    }

    positional.push(arg)
  }

  if (positional.length > 1) {
    throw new Error(`expected one input file, got ${positional.length}`)
  }
  options.input = positional[0]
  if (options.noSchemaFile) options.schemaFile = false
  if (options.noHeader) options.hasHeader = false

  return options
}

export const HELP = `jexidb-import — convert CSV, TSV, NDJSON and JSON files into a JexiDB (.jdb) database

Usage
  jexidb-import <input> [options]

Options
  -o, --out <file>        output .jdb file (default: input name with .jdb)
  -f, --format <format>   csv | tsv | ndjson | json (default: from extension, then sniffed)
      --delimiter <char>  CSV delimiter (or "tab", "semicolon", "pipe"); auto-detected by default
      --schema <file>     JSON schema to use instead of inferring (field -> type)
      --write-schema [f]  save the resolved schema as JSON and exit (default: <out>.schema.json)
      --index <field>     index a field; repeatable or comma-separated
      --term-mapping <f>  enable term mapping for a field; repeatable or comma-separated
      --batch-size <n>    records per write batch (default: 1000)
      --limit <n>         import at most n records
      --no-header         CSV/TSV has no header row (columns become column_1, column_2, ...)
      --dry-run           scan and report the schema without writing anything
      --force             overwrite the output file if it exists
      --no-schema-file    do not write <out>.schema.json next to the database
      --json              print the report as JSON
  -q, --quiet             suppress progress output
  -h, --help              show this help
  -v, --version           print the version

Recommended flow
  jexidb-import data.csv --dry-run          # inspect the inferred types
  jexidb-import data.csv --write-schema s.json
  jexidb-import data.csv --schema s.json -o data.jdb

Types: string, number, boolean, array:string, array:number, array:boolean, array, object, auto
Numbers are only inferred when every non-empty value is a plain decimal, so "007" and
"12345-6" stay strings. Review the dry run before importing real data.
`
