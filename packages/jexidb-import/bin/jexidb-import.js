#!/usr/bin/env node
import { main } from '../src/cli.mjs'

main(process.argv.slice(2)).then(code => {
  process.exitCode = code
}).catch(error => {
  process.stderr.write(`error: ${error.stack || error.message}\n`)
  process.exitCode = 1
})
