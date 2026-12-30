import { existsSync } from 'node:fs'
import { parseArgs } from 'node:util'
import { AshbyClient } from './client.ts'
import { Store } from './store.ts'
import { sync } from './sync.ts'

const USAGE = `Usage:
  npm run cli -- sync   --db <file> [--full] <resource>...
  npm run cli -- status --db <file> <resource>...

A resource is the part before ".list", for example: candidate job application
sync reads the API key from ASHBY_API_KEY. ASHBY_BASE_URL overrides the server.
--full reads everything again, which also removes records deleted at the source.`

async function main(): Promise<void> {
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: { db: { type: 'string' }, full: { type: 'boolean' } },
  })
  const [command, ...resources] = positionals
  const known = command === 'sync' || command === 'status'
  if (!known || !values.db || resources.length === 0 || !resources.every((name) => /^[A-Za-z]+$/.test(name))) {
    throw new Error(USAGE)
  }

  if (command === 'status') {
    if (!existsSync(values.db)) throw new Error(`no such database: ${values.db}`)
    const store = new Store(values.db, { readOnly: true })
    for (const resource of resources) {
      const { records, syncToken } = store.snapshot(resource)
      const run = store.savedRun(resource)
      const unfinished = run ? `${run.mode} run stopped after ${run.pages} page(s)` : 'none'
      console.log(
        `${resource}: ${records.length} records, sync token ${syncToken ? 'stored' : 'missing'}, unfinished run: ${unfinished}`,
      )
    }
    store.close()
    return
  }

  const apiKey = process.env.ASHBY_API_KEY
  if (!apiKey) throw new Error('ASHBY_API_KEY is not set')
  const client = new AshbyClient({ apiKey, baseUrl: process.env.ASHBY_BASE_URL })
  const store = new Store(values.db)
  for (const resource of resources) {
    try {
      const result = await sync(store, resource, (body) => client.list(`${resource}.list`, body), { full: values.full })
      console.log(
        `${resource}: ${result.mode} sync (${result.reason}), ${result.pages} page(s), ${result.removed} removed` +
          (result.resumed ? ', resumed' : ''),
      )
    } catch (error) {
      process.exitCode = 1
      console.error(`${resource}: ${(error as Error).message}`)
    }
  }
  store.close()
}

main().catch((error: Error) => {
  console.error(error.message)
  process.exitCode = 1
})
