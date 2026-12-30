// Runs one sync in its own process and kills itself with SIGKILL at a chosen point.
// Arguments: database, server URL, page size, kill point ("5" = fifth hook call, "after:2" = second finished commit).
import { AshbyClient } from '../src/client.ts'
import { Store } from '../src/store.ts'
import { sync } from '../src/sync.ts'

const [db, baseUrl, limit, killAt] = process.argv.slice(2) as [string, string, string, string]
const [phase, number] = killAt.includes(':') ? killAt.split(':') : [null, killAt]

let calls = 0
const store = new Store(db, {
  hook: (when) => {
    if (phase !== null && when !== phase) return
    if (++calls !== Number(number)) return
    process.kill(process.pid, 'SIGKILL')
    for (;;); // Run nothing more while the signal is on its way.
  },
})
const client = new AshbyClient({ baseUrl, apiKey: 'simulated' })
await sync(store, 'candidate', (body) => client.list('candidate.list', body), { limit: Number(limit) })
store.close()
