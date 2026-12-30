// Walks through the failure cases against the SIMULATED server in src/simulator.ts.
import { mkdtempSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { AshbyClient, CircuitBreaker } from '../src/client.ts'
import { Simulator } from '../src/simulator.ts'
import { Store } from '../src/store.ts'
import { sync, type SyncOptions } from '../src/sync.ts'
import { syncInChild } from '../test/helpers.ts'

const db = join(mkdtempSync(join(tmpdir(), 'ashby-sync-guard-demo-')), 'demo.db')
const sim = new Simulator()
const url = await sim.start()
const client = new AshbyClient({
  baseUrl: url,
  apiKey: 'simulated',
  breaker: new CircuitBreaker({ threshold: 5, cooldownMs: 2000 }),
  baseDelayMs: 20,
})

function step(title: string): void {
  console.log(`\n${title}`)
}

function show(): void {
  const reader = new Store(db, { readOnly: true })
  const { records } = reader.snapshot('candidate')
  const run = reader.savedRun('candidate')
  reader.close()
  const same = JSON.stringify(records) === JSON.stringify(sim.expected())
  console.log(`  reader sees ${records.length} records, ${same ? 'same as the source' : 'behind the source'}`)
  if (run) console.log(`  unfinished ${run.mode} run, ${run.pages} page(s) saved`)
}

async function runSync(options: SyncOptions = {}): Promise<void> {
  const requestsBefore = sim.requests.length
  const store = new Store(db)
  try {
    const result = await sync(store, 'candidate', (body) => client.list('candidate.list', body), { limit: 2, ...options })
    const resumed = result.resumed ? ', resumed' : ''
    console.log(`  ${result.mode} sync (${result.reason}): ${result.pages} page(s), ${result.removed} removed${resumed}`)
  } catch (error) {
    console.log(`  ${(error as Error).name}: ${(error as Error).message.replace(/ for another \d+ ms/, '')}`)
  } finally {
    store.close()
  }
  console.log(`  requests sent: ${sim.requests.length - requestsBefore}`)
  show()
}

console.log('SIMULATED server, made-up records, fake clock. This is not Ashby.')

step('1. First sync of 7 records, 2 per page')
for (let i = 1; i <= 7; i++) sim.put(`c${i}`, `Candidate ${i}`)
await runSync()

step('2. One record changes: incremental sync')
sim.put('c4', 'Candidate 4 changed')
await runSync()

step('3. Five records change. The process is killed after saving 1 page')
for (const i of [1, 2, 3, 5, 6]) sim.put(`c${i}`, `Candidate ${i} changed`)
console.log(`  child process ended by ${await syncInChild(db, url, 'after:2')}`)
show()
console.log('  The next process:')
await runSync()

step('4. A record is deleted. The simulated incremental sync does not report it')
sim.delete('c7')
await runSync()

step('5. 15 days pass: sync_token_expired. The full sync also finds the deletion')
sim.advanceDays(15)
await runSync()

step('6. Too many changes: incremental_sync_too_large (limit lowered to 2 pages here)')
sim.maxIncrementalPages = 2
for (let i = 1; i <= 6; i++) sim.put(`c${i}`, `Candidate ${i} changed again`)
await runSync()

step('7. The server goes down: retries, then the circuit opens')
sim.put('c8', 'Candidate 8')
sim.faults.push(...Array(5).fill({ status: 503 }))
await runSync()
await runSync()
await runSync()
console.log('  The server is back and the cooldown is over:')
await new Promise((resolve) => setTimeout(resolve, 2050))
await runSync()

await sim.stop()
