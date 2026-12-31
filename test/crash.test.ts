// Kills a real process at every commit point and compares the end state with an uninterrupted run.
import assert from 'node:assert/strict'
import { test, type TestContext } from 'node:test'
import type { Simulator } from '../src/simulator.ts'
import { RepeatedCursorError, Store } from '../src/store.ts'
import { read, startSimulator, syncInChild, syncOnce, tempDb, testClient } from './helpers.ts'

type Scenario = {
  name: string
  commits: string[]
  /** Changes at the source after a first complete sync. Absent: the database starts empty. */
  change?: (sim: Simulator) => void
  /** Start from a first full sync that died after two pages and whose cursor has expired since. */
  expiredCursor?: boolean
}

const changeMany = (sim: Simulator) => {
  for (const i of [1, 2, 3, 4, 5, 6]) sim.put(`c${i}`, `Candidate ${i} changed`)
  sim.put('c9', 'Candidate 9')
  sim.delete('c7')
}

const SCENARIOS: Scenario[] = [
  { name: 'first full sync', commits: ['begin', 'page', 'page', 'page', 'publish'] },
  {
    name: 'incremental sync',
    commits: ['begin', 'page', 'page', 'publish'],
    change: (sim) => {
      for (const i of [1, 3, 5, 6]) sim.put(`c${i}`, `Candidate ${i} changed`)
      sim.put('c9', 'Candidate 9')
    },
  },
  {
    name: 'full sync after an expired token',
    commits: ['begin', 'begin', 'page', 'page', 'page', 'publish'],
    change: (sim) => {
      changeMany(sim)
      sim.advanceDays(15)
    },
  },
  {
    name: 'full sync after a too-large refusal',
    commits: ['begin', 'page', 'page', 'begin', 'page', 'page', 'page', 'publish'],
    change: (sim) => {
      changeMany(sim)
      sim.maxIncrementalPages = 2
    },
  },
  {
    name: 'restart after an expired cursor',
    commits: ['begin', 'page', 'page', 'page', 'publish'],
    expiredCursor: true,
  },
]

async function prepare(t: TestContext, scenario: Scenario) {
  const { sim, url } = await startSimulator(t, 7)
  const db = tempDb()
  const client = testClient(url)
  if (scenario.change) {
    await syncOnce(db, client)
    scenario.change(sim)
  } else {
    new Store(db).close()
  }
  if (scenario.expiredCursor) {
    assert.equal(await syncInChild(db, url, 'after:3'), 'SIGKILL')
    sim.advanceDays(15)
  }
  sim.requests.length = 0
  return { sim, url, db, client, before: published(db) }
}

function published(db: string) {
  const { records, syncToken } = read(db)
  return { records, syncToken }
}

for (const scenario of SCENARIOS) {
  // Every kill has its own database and server, so a few can run at once.
  test(`killed at every commit point: ${scenario.name}`, { concurrency: 4 }, async (t) => {
    const reference = await prepare(t, scenario)
    const points: string[] = []
    await syncOnce(reference.db, reference.client, { hook: (when, kind) => points.push(`${when} ${kind}`) })
    const finished = published(reference.db)
    assert.deepEqual(finished.records, reference.sim.expected())
    assert.notEqual(finished.syncToken, null)
    assert.deepEqual(points.filter((point) => point.startsWith('after')), scenario.commits.map((kind) => `after ${kind}`))

    const kills = points.map((point, index) =>
      t.test(`#${index + 1} ${point}`, async (t) => {
        const { sim, url, db, client, before } = await prepare(t, scenario)
        assert.equal(await syncInChild(db, url, String(index + 1)), 'SIGKILL')

        // Straight after the crash a reader sees the old dataset or the new one, never a mix.
        assert.deepEqual(published(db), point === 'after publish' ? finished : before)

        await syncOnce(db, client)
        assert.deepEqual(published(db), finished)
        assert.equal(read(db).run, null)

        // A committed page is not fetched again. At most the request in flight is repeated.
        const repeated = sim.requests.length - reference.sim.requests.length
        assert.ok(repeated <= (point === 'after page' ? 0 : 1), `${repeated} requests repeated`)
      }),
    )
    await Promise.all(kills)
  })
}

test('killed at every commit point: a run discarded for a repeated cursor', { concurrency: 4 }, async (t) => {
  const stuck: Scenario = {
    name: 'repeated cursor',
    commits: ['begin', 'page', 'discard'],
    change: (sim) => {
      changeMany(sim)
      sim.stuckCursor = true
    },
  }
  const reference = await prepare(t, stuck)
  const points: string[] = []
  const hook = (when: string, kind: string) => void points.push(`${when} ${kind}`)
  await assert.rejects(syncOnce(reference.db, reference.client, { hook }), RepeatedCursorError)
  assert.deepEqual(points, stuck.commits.flatMap((kind) => [`before ${kind}`, `after ${kind}`]))
  assert.deepEqual(published(reference.db), reference.before)
  reference.sim.stuckCursor = false
  await syncOnce(reference.db, reference.client)
  const finished = published(reference.db)
  assert.notDeepEqual(finished, reference.before)

  const kills = points.map((point, index) =>
    t.test(`#${index + 1} ${point}`, async (t) => {
      const { sim, url, db, client, before } = await prepare(t, stuck)
      assert.equal(await syncInChild(db, url, String(index + 1)), 'SIGKILL')
      assert.deepEqual(published(db), before)

      // The server recovers. Whether or not the discard was saved, the next sync must finish.
      sim.stuckCursor = false
      await syncOnce(db, client)
      assert.deepEqual(published(db), finished)
      assert.equal(read(db).run, null)
    }),
  )
  await Promise.all(kills)
})

test('a process killed after every single commit still finishes', async (t) => {
  const { sim, url } = await startSimulator(t, 7)
  const db = tempDb()
  let kills = 0
  while ((await syncInChild(db, url, 'after:1')) === 'SIGKILL') {
    kills++
    if (read(db).run === null) break
  }
  assert.equal(kills, 5)
  assert.deepEqual(read(db).records, sim.expected())
})

test('a run left by a crash is continued and says so', async (t) => {
  const { url } = await startSimulator(t, 7)
  const db = tempDb()
  await syncInChild(db, url, 'after:3')
  assert.equal(read(db).run?.pages, 2)
  const result = await syncOnce(db, testClient(url))
  assert.deepEqual([result.resumed, result.pages], [true, 4])
  assert.equal(read(db).records.length, 7)
})
