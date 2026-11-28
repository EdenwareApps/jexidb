import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { parseArgs, HELP } from './args.mjs'
import { convert, writeSchemaFile, defaultOutput, ImportError } from './convert.mjs'

const pkg = JSON.parse(readFileSync(fileURLToPath(new URL('../package.json', import.meta.url)), 'utf8'))

function pad (text, width) {
  const value = String(text)
  return value.length >= width ? value : value + ' '.repeat(width - value.length)
}

function printReport (report, { dryRun, quiet }) {
  if (quiet) return

  const lines = []
  const delimiter = report.delimiter === '\t' ? 'tab' : report.delimiter
  lines.push(`Input:    ${report.input} (${report.format}${delimiter ? `, delimiter "${delimiter}"` : ''})`)
  if (report.scannedRecords !== null) lines.push(`Scanned:  ${report.scannedRecords} record(s)`)
  lines.push(`Output:   ${report.output || `${defaultOutput(report.input)} (dry run, not written)`}`)
  lines.push('')

  const rows = Object.entries(report.fields).map(([field, type]) => {
    const note = report.notes[field]
    return {
      field,
      type,
      values: note ? note.values : '-',
      empty: note ? note.empty : '-'
    }
  })

  const widths = {
    field: Math.max(5, ...rows.map(row => row.field.length)),
    type: Math.max(4, ...rows.map(row => String(row.type).length)),
    values: Math.max(6, ...rows.map(row => String(row.values).length)),
    empty: Math.max(5, ...rows.map(row => String(row.empty).length))
  }

  lines.push(`${pad('Field', widths.field)}  ${pad('Type', widths.type)}  ${pad('Values', widths.values)}  ${pad('Empty', widths.empty)}`)
  lines.push(`${'-'.repeat(widths.field)}  ${'-'.repeat(widths.type)}  ${'-'.repeat(widths.values)}  ${'-'.repeat(widths.empty)}`)
  for (const row of rows) {
    lines.push(
      `${pad(row.field, widths.field)}  ${pad(row.type, widths.type)}  ${pad(row.values, widths.values)}  ${pad(row.empty, widths.empty)}`
    )
  }

  if (report.indexes.length) lines.push('', `Indexes:  ${report.indexes.join(', ')}`)
  if (report.termMappingFields.length) {
    lines.push(`Term map: ${report.termMappingFields.join(', ')}`)
  }

  if (report.warnings.length) {
    lines.push('', 'Warnings:')
    for (const warning of report.warnings) lines.push(`  - ${warning}`)
  }

  if (dryRun && report.samples.length) {
    lines.push('', 'Sample record:')
    lines.push(JSON.stringify(report.samples[0], null, 2))
    lines.push('', 'Nothing was written. Re-run without --dry-run to import, or use --write-schema to review the schema.')
  }

  process.stdout.write(lines.join('\n') + '\n')
}

export async function main (argv) {
  let options
  try {
    options = parseArgs(argv)
  } catch (error) {
    process.stderr.write(`${error.message}\n`)
    return 2
  }

  if (options.help) {
    process.stdout.write(HELP)
    return 0
  }
  if (options.version) {
    process.stdout.write(`${pkg.version}\n`)
    return 0
  }
  if (!options.input) {
    process.stderr.write(HELP)
    return 2
  }

  const dryRun = options.dryRun || options.writeSchema !== undefined

  try {
    const report = await convert({
      ...options,
      dryRun,
      onProgress: (inserted, total) => {
        if (options.quiet || options.json) return
        if (!process.stderr.isTTY) return
        const totalText = total ? `/${total}` : ''
        process.stderr.write(`\r  imported ${inserted}${totalText}`)
        if (total && inserted >= total) process.stderr.write('\n')
      }
    })

    if (!dryRun && process.stderr.isTTY && !options.quiet && !options.json) {
      process.stderr.write('\n')
    }

    if (options.writeSchema !== undefined) {
      const target = options.writeSchema || `${defaultOutput(report.input).replace(/\.jdb$/, '')}.schema.json`
      await writeSchemaFile(target, report)
      printReport({ ...report, warnings: report.warnings }, { dryRun: true, quiet: options.quiet || options.json })
      if (!options.quiet && !options.json) process.stdout.write(`\nSchema written to ${target}\n`)
    } else if (options.json) {
      process.stdout.write(JSON.stringify({ ...report, dryRun }, null, 2) + '\n')
    } else {
      printReport(report, { dryRun, quiet: options.quiet })
      if (!dryRun) {
        process.stdout.write(`\nImported ${report.importedRecords} record(s) into ${report.output}\n`)
        if (report.schemaFile) {
          process.stdout.write(
            `Schema saved to ${report.schemaFile} — JexiDB needs it to reopen the database as { fields: ... }\n`
          )
        }
      }
    }

    return 0
  } catch (error) {
    if (error instanceof ImportError) {
      process.stderr.write(`error: ${error.message}\n`)
      return 1
    }
    process.stderr.write(`error: ${error.stack || error.message}\n`)
    return 1
  }
}
