import { readFileSync } from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { parseArgs, HELP } from './args.mjs'
import { convert, writeSchemaFile, defaultOutput, ImportError } from './convert.mjs'

const pkg = JSON.parse(readFileSync(fileURLToPath(new URL('../package.json', import.meta.url)), 'utf8'))

function pad (text, width) {
  const value = String(text)
  return value.length >= width ? value : value + ' '.repeat(width - value.length)
}

function printSchema (report) {
  const lines = []
  const delimiter = report.delimiter === '\t' ? 'tab' : report.delimiter
  lines.push(`Input:    ${report.input} (${report.format}${delimiter ? `, delimiter "${delimiter}"` : ''})`)
  if (report.scannedRecords !== null) lines.push(`Scanned:  ${report.scannedRecords} record(s)`)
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

  if (report.samples.length) {
    lines.push('', 'First record:')
    lines.push(JSON.stringify(report.samples[0], null, 2))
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
  const silent = options.quiet || options.json

  try {
    const report = await convert({
      ...options,
      dryRun,
      // Printed before anything is written, so the schema in use is never a surprise.
      onScanned: info => { if (!silent) printSchema(info) },
      onProgress: (inserted, total) => {
        if (silent) return
        if (!process.stderr.isTTY) return
        const totalText = total ? `/${total}` : ''
        process.stderr.write(`\r  imported ${inserted}${totalText}`)
        if (total && inserted >= total) process.stderr.write('\n')
      }
    })

    if (!dryRun && !silent && process.stderr.isTTY) process.stderr.write('\n')

    if (options.writeSchema !== undefined) {
      const target = path.resolve(
        options.writeSchema || `${defaultOutput(report.input).replace(/\.jdb$/i, '')}.schema.json`
      )
      await writeSchemaFile(target, report)
      if (!silent) {
        process.stdout.write(
          `\nSchema written to ${target}\n` +
          'Review or edit it, then import with:\n' +
          `  jexidb-import ${report.input} --schema ${target}\n`
        )
      }
      return 0
    }

    if (options.json) {
      process.stdout.write(JSON.stringify({ ...report, dryRun }, null, 2) + '\n')
      return 0
    }

    if (dryRun) {
      process.stdout.write(
        '\nNothing was written. Re-run without --dry-run to import, or use --write-schema to save this schema.\n'
      )
      return 0
    }

    if (!options.quiet) {
      // Warnings raised while writing are not part of the table printed above.
      const late = report.warnings.filter(warning => /duplicate id|insertBatch reported/.test(warning))
      if (late.length) {
        process.stdout.write('\nWarnings:')
        for (const warning of late) process.stdout.write(`\n  - ${warning}`)
        process.stdout.write('\n')
      }
      const verified = report.countedRecords === report.importedRecords ? ' (verified)' : ''
      process.stdout.write(
        `\nImported ${report.importedRecords} record(s) into ${report.output}${verified}\n`
      )
      if (report.schemaFile) {
        process.stdout.write(
          `Schema saved to ${report.schemaFile} — pass it back as { fields } to reopen the database.\n`
        )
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
