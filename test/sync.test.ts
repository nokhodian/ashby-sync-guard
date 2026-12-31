import assert from 'node:assert/strict'
import { statSync } from 'node:fs'
import { test } from 'node:test'
import { ApiError } from '../src/client.ts'
import { ConcurrentSyncError, RepeatedCursorError, Store } from '../src/store.ts'
import { sync } from '../src/sync.ts'
import { PAGE_SIZE, read, RESOURCE, startSimulator, syncOnce, tempDb, testClient } from './helpers.ts'

const sentToken = (body: Record<string, unknown>) => 'syncToken' in body
const sentCursor = (body: Record<string, unknown>) => 'cursor' in body

test('a full sync, then an incremental sync that fetches only changes', async (t) => {
  const { sim, url } = await startSimulator(t, 7)
  const db = tempDb()
  const client = testClient(url)
  assert.equal((await syncOnce(db, client)).mode, 'full')
  assert.equal(sim.requests.length, 4)
  assert.equal(statSync(db).mode & 0o077, 0, 'only the owner may read the file')

  sim.put('c2', 'Candidate 2 changed')
  const result = await syncOnce(db, client)
  assert.deepEqual([result.mode, result.pages], ['incremental', 1])
  assert.equal(sim.requests.length, 5)
  assert.deepEqual(read(db).records, sim.expected())
})

test('token expired before the sync: full sync without token and cursor', async (t) => {
  const { sim, url } = await startSimulator(t, 7)
  const db = tempDb()
  const client = testClient(url)
  await syncOnce(db, client)
  sim.delete('c3')
  sim.advanceDays(15)
  sim.requests.length = 0

  const result = await syncOnce(db, client)
  assert.deepEqual([result.mode, result.reason, result.removed], ['full', 'sync_token_expired', 1])
  assert.deepEqual(sim.requests.map(sentToken), [true, false, false, false])
  assert.equal(sentCursor(sim.requests[1]!), false)
  assert.deepEqual(read(db).records, sim.expected())
})

test('token expired in the middle of a sync: the cursor is dropped too', async (t) => {
  const { sim, url } = await startSimulator(t, 7)
  const db = tempDb()
  const client = testClient(url)
  await syncOnce(db, client)
  for (let i = 1; i <= 7; i++) sim.put(`c${i}`, `Candidate ${i} changed`)
  sim.requests.length = 0
  sim.onRequest = (count) => {
    if (count === 3) sim.advanceDays(15)
  }

  const result = await syncOnce(db, client)
  assert.deepEqual(result.restarts, ['sync_token_expired'])
  assert.deepEqual([sentToken(sim.requests[2]!), sentCursor(sim.requests[2]!)], [true, true])
  assert.deepEqual([sentToken(sim.requests[3]!), sentCursor(sim.requests[3]!)], [false, false])
  // Keeping the cursor would skip c1 to c4, and the full pass would then delete them.
  assert.deepEqual(read(db).records, sim.expected())
})

test('too-large refusal at the documented limit of 100 pages: full sync', async (t) => {
  const { sim, url } = await startSimulator(t, 101)
  const db = tempDb()
  const client = testClient(url)
  await syncOnce(db, client, { limit: 100 })
  for (let i = 1; i <= 101; i++) sim.put(`c${i}`, `Candidate ${i} changed`)
  sim.requests.length = 0

  const result = await syncOnce(db, client, { limit: 1 })
  assert.deepEqual([result.mode, result.reason, result.pages], ['full', 'incremental_sync_too_large', 101])
  assert.equal(sim.requests.filter(sentToken).length, 101)
  assert.equal(sentCursor(sim.requests[101]!), false)
  assert.deepEqual(read(db).records, sim.expected())
})

test('cursor expired after a long stop: same sync again from the first page', async (t) => {
  const { sim, url } = await startSimulator(t, 7)
  const db = tempDb()
  const client = testClient(url)
  sim.onRequest = (count) => {
    if (count === 2) sim.faults.push(...Array(4).fill({ status: 503 }))
  }
  await assert.rejects(syncOnce(db, client), /HTTP 503/)
  assert.equal(read(db).run?.pages, 1)

  sim.onRequest = () => {}
  sim.advanceDays(15)
  const result = await syncOnce(db, client)
  assert.deepEqual([result.mode, result.restarts, result.pages], ['full', ['next_cursor_expired'], 4])
  assert.deepEqual(read(db).records, sim.expected())
})

for (const [code, mode] of [
  ['sync_token_invalid', 'full'],
  ['cursor_invalid', 'incremental'],
  ['invalid_next_cursor', 'incremental'],
] as const) {
  test(`${code} in the middle of an incremental sync: ${mode} sync from the first page`, async (t) => {
    const { sim, url } = await startSimulator(t, 7)
    const db = tempDb()
    const client = testClient(url)
    await syncOnce(db, client)
    for (const i of [1, 3, 5]) sim.put(`c${i}`, `Candidate ${i} changed`)

    const sent: Record<string, unknown>[] = []
    const store = new Store(db)
    t.after(() => store.close())
    const result = await sync(
      store,
      RESOURCE,
      (body) => {
        sent.push(body)
        if (sent.length === 2) throw new ApiError(code, 'refused by the test')
        return client.list('candidate.list', body)
      },
      { limit: PAGE_SIZE },
    )
    assert.deepEqual([result.mode, result.restarts], [mode, [code]])
    assert.deepEqual([sentCursor(sent[1]!), sentCursor(sent[2]!), sentToken(sent[2]!)], [true, false, mode === 'incremental'])
    assert.deepEqual(read(db).records, sim.expected())
  })
}

test('a page delivered twice and an empty page in the middle change nothing', async (t) => {
  const { sim, url } = await startSimulator(t, 7)
  sim.repeatPageAt.add(2)
  sim.emptyPageAt.add(4)
  const db = tempDb()
  const result = await syncOnce(db, testClient(url))
  assert.equal(result.pages, 6)
  assert.deepEqual(read(db).records, sim.expected())
})

test('a repeated cursor stops the sync, keeps live data and does not block the next sync', async (t) => {
  const { sim, url } = await startSimulator(t, 7)
  const db = tempDb()
  const client = testClient(url)
  await syncOnce(db, client)
  const before = read(db)
  sim.put('c1', 'Candidate 1 changed')
  sim.stuckCursor = true
  await assert.rejects(syncOnce(db, client), RepeatedCursorError)
  assert.deepEqual(read(db), before)

  sim.stuckCursor = false
  await syncOnce(db, client)
  assert.deepEqual(read(db).records, sim.expected())
})

test('a reader sees the old dataset until the publish commits, then the new one', async (t) => {
  const { sim, url } = await startSimulator(t, 7)
  const db = tempDb()
  const client = testClient(url)
  await syncOnce(db, client)
  const old = read(db).records
  for (const i of [1, 4, 6]) sim.put(`c${i}`, `Candidate ${i} changed`)
  sim.delete('c2')
  sim.advanceDays(15)

  const views: string[] = []
  await syncOnce(db, client, {
    hook: (when, kind) => {
      const { records } = read(db)
      const isNew = when === 'after' && kind === 'publish'
      assert.deepEqual(records, isNew ? sim.expected() : old, `${when} ${kind}`)
      views.push(isNew ? 'new' : 'old')
    },
  })
  assert.deepEqual([views.length, views.at(-1), views.at(-2)], [11, 'new', 'old'])
})

test('stale records go only after a complete full pass', async (t) => {
  const { sim, url } = await startSimulator(t, 7)
  const db = tempDb()
  const client = testClient(url)
  await syncOnce(db, client)
  sim.delete('c5')

  assert.equal((await syncOnce(db, client)).mode, 'incremental')
  assert.equal(read(db).records.length, 7, 'an incremental sync proves nothing about missing records')

  sim.requests.length = 0
  sim.onRequest = (count) => {
    if (count === 3) sim.faults.push(...Array(4).fill('drop')) // the last page
  }
  await assert.rejects(syncOnce(db, client, { full: true }))
  assert.equal(read(db).run?.pages, 2)
  assert.equal(read(db).records.length, 7, 'an unfinished full pass removes nothing')

  sim.onRequest = () => {}
  sim.faults.length = 0
  const result = await syncOnce(db, client, { full: true })
  assert.deepEqual([result.resumed, result.removed], [true, 1])
  assert.deepEqual(read(db).records, sim.expected())
})

test('changed filters start a full sync, reordered ones do not', async (t) => {
  const { url } = await startSimulator(t, 3)
  const db = tempDb()
  const client = testClient(url)
  await syncOnce(db, client, { filters: { a: 1, b: 2 } })
  assert.equal((await syncOnce(db, client, { filters: { b: 2, a: 1 } })).mode, 'incremental')
  assert.equal((await syncOnce(db, client, { filters: { a: 1 } })).mode, 'full')
})

test('two syncs on one database: the slower one is refused, the data is right', async (t) => {
  const { sim, url } = await startSimulator(t, 7)
  const db = tempDb()
  const client = testClient(url)
  const results = await Promise.allSettled([syncOnce(db, client), syncOnce(db, client)])
  const refused = results.filter((result) => result.status === 'rejected')
  assert.equal(refused.length, 1)
  assert.ok(refused[0]!.reason instanceof ConcurrentSyncError)
  assert.deepEqual(read(db).records, sim.expected())
})
