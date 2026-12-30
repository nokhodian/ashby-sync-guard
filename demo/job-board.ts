// Read-only and live: copies Ashby's own public job board. No key needed.
// This API is one response without cursor or sync token, so it only shows the publish step.
import { mkdtempSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { AshbyClient } from '../src/client.ts'
import { Store } from '../src/store.ts'
import { sync } from '../src/sync.ts'

const BOARD = 'Ashby'
const client = new AshbyClient()
const store = new Store(join(mkdtempSync(join(tmpdir(), 'ashby-sync-guard-board-')), 'board.db'))

async function fetchBoard() {
  const page = await client.jobBoard(BOARD)
  // A full pass over an empty answer would remove every stored job.
  if (page.results.length === 0) throw new Error('the job board is empty, nothing published')
  return page
}

console.log(`LIVE: https://api.ashbyhq.com/posting-api/job-board/${BOARD}`)
for (const label of ['first sync', 'second sync']) {
  // The documented example has no id field, so the job URL is the key.
  const result = await sync(store, 'jobBoard', fetchBoard, { idOf: (job) => job.jobUrl })
  const { records, syncToken } = store.snapshot('jobBoard')
  console.log(
    `${label}: ${result.mode} (${result.reason}), ${records.length} jobs, ${result.removed} removed, sync token: ${syncToken ?? 'none'}`,
  )
}
store.close()
