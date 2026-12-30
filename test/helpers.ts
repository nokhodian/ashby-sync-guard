import { spawn } from 'node:child_process'
import { mkdtempSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import type { TestContext } from 'node:test'
import { fileURLToPath } from 'node:url'
import { AshbyClient, type ClientOptions } from '../src/client.ts'
import { Simulator } from '../src/simulator.ts'
import { Store, type CommitHook } from '../src/store.ts'
import { sync, type SyncOptions } from '../src/sync.ts'

export const RESOURCE = 'candidate'
export const PAGE_SIZE = 2

export function tempDb(): string {
  return join(mkdtempSync(join(tmpdir(), 'ashby-sync-guard-')), 'test.db')
}

/** A simulated server holding c1..cN. */
export async function startSimulator(t: TestContext, count: number): Promise<{ sim: Simulator; url: string }> {
  const sim = new Simulator()
  for (let i = 1; i <= count; i++) sim.put(`c${i}`, `Candidate ${i}`)
  const url = await sim.start()
  t.after(() => sim.stop())
  return { sim, url }
}

/** A client that does not really wait between retries. */
export function testClient(url: string, options: ClientOptions = {}): AshbyClient {
  return new AshbyClient({ baseUrl: url, apiKey: 'simulated', sleep: async () => {}, ...options })
}

/** Opens the database, runs one sync in this process and closes it again. */
export async function syncOnce(
  db: string,
  client: AshbyClient,
  options: SyncOptions & { hook?: CommitHook } = {},
) {
  const { hook, ...syncOptions } = options
  const store = new Store(db, { hook })
  try {
    return await sync(store, RESOURCE, (body) => client.list('candidate.list', body), { limit: PAGE_SIZE, ...syncOptions })
  } finally {
    store.close()
  }
}

/** What an independent reader sees. */
export function read(db: string) {
  const store = new Store(db, { readOnly: true })
  try {
    return { ...store.snapshot(RESOURCE), run: store.savedRun(RESOURCE) }
  } finally {
    store.close()
  }
}

/** Runs the sync in a child process that kills itself. Resolves to the signal that ended it, or null. */
export function syncInChild(db: string, url: string, killAt: string): Promise<NodeJS.Signals | null> {
  const script = fileURLToPath(new URL('child.ts', import.meta.url))
  const args = ['--disable-warning=ExperimentalWarning', script, db, url, String(PAGE_SIZE), killAt]
  const child = spawn(process.execPath, args, { stdio: ['ignore', 'ignore', 'inherit'] })
  return new Promise((resolve, reject) => {
    child.on('error', reject)
    child.on('exit', (code, signal) => (code ? reject(new Error(`child exited with ${code}`)) : resolve(signal)))
  })
}
