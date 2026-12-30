import assert from 'node:assert/strict'
import { test } from 'node:test'
import { AshbyClient, ApiError, CircuitBreaker, CircuitOpenError, toApiError, TransientError } from '../src/client.ts'
import type { Fault } from '../src/simulator.ts'
import { read, startSimulator, syncOnce, tempDb, testClient } from './helpers.ts'

const down = (times: number): Fault[] => Array(times).fill({ status: 503 })

test('the three documented error shapes', () => {
  const code = 'some_code'
  const message = 'text'
  assert.equal(toApiError({ success: false, errors: [{ code, message }] }).code, code)
  assert.equal(toApiError({ success: false, errors: [code], errorInfo: { code, message } }).code, code)
  assert.equal(toApiError({ success: false, errorInfo: { code, message } }).code, code)
  assert.equal(toApiError({ success: false }).code, 'unknown_error')
})

test('a server that fails for a while: retries with growing waits', async (t) => {
  const { sim, url } = await startSimulator(t, 3)
  sim.faults.push({ status: 500 }, 'drop', 'garbage')
  const waits: number[] = []
  const client = testClient(url, { baseDelayMs: 100, random: () => 1, sleep: async (ms) => void waits.push(ms) })
  const db = tempDb()
  await syncOnce(db, client)
  assert.deepEqual(waits, [100, 200, 400])
  assert.deepEqual(read(db).records, sim.expected())
})

test('waits are capped, and random below the cap', async (t) => {
  const { sim, url } = await startSimulator(t, 1)
  sim.faults.push(...down(3))
  const waits: number[] = []
  const client = testClient(url, { baseDelayMs: 100, maxDelayMs: 150, random: () => 0.5, sleep: async (ms) => void waits.push(ms) })
  await client.list('candidate.list', {})
  assert.deepEqual(waits, [50, 75, 75])
})

test('a server that never answers: the request times out and is retried', async (t) => {
  const { sim, url } = await startSimulator(t, 1)
  sim.faults.push('hang')
  await testClient(url, { timeoutMs: 200 }).list('candidate.list', {})
  assert.equal(sim.requests.length, 2)
})

test('Retry-After is respected, and opens the circuit if it is too long to wait', async (t) => {
  const { sim, url } = await startSimulator(t, 1)
  const waits: number[] = []
  const client = testClient(url, { maxDelayMs: 5000, sleep: async (ms) => void waits.push(ms) })
  sim.faults.push({ status: 429, retryAfter: '3' })
  await client.list('candidate.list', {})
  assert.deepEqual(waits, [3000])

  sim.faults.push({ status: 429, retryAfter: '60' })
  await assert.rejects(client.list('candidate.list', {}), TransientError)
  await assert.rejects(client.list('candidate.list', {}), CircuitOpenError)
  assert.equal(sim.requests.length, 3)
})

test('the circuit opens, sends nothing, tries once, and closes again', async (t) => {
  const { sim, url } = await startSimulator(t, 7)
  const db = tempDb()
  let now = 0
  const breaker = new CircuitBreaker({ threshold: 5, cooldownMs: 1000, now: () => now })
  const client = testClient(url, { breaker })
  await syncOnce(db, client)
  sim.delete('c1')
  const before = read(db).records
  sim.requests.length = 0

  sim.faults.push(...down(6))
  await assert.rejects(syncOnce(db, client), TransientError) // 4 attempts
  await assert.rejects(syncOnce(db, client), TransientError) // the 5th failure opens the circuit
  assert.equal(breaker.state, 'open')
  await assert.rejects(syncOnce(db, client), CircuitOpenError)
  assert.equal(sim.requests.length, 5, 'an open circuit sends nothing')

  now = 1000
  assert.equal(breaker.state, 'half-open')
  await assert.rejects(syncOnce(db, client), TransientError) // the trial fails, so it opens again at once
  assert.equal(sim.requests.length, 6)
  assert.equal(breaker.state, 'open')
  assert.deepEqual(read(db).records, before, 'stale data stays readable')

  now = 2000
  await syncOnce(db, client, { full: true })
  assert.equal(breaker.state, 'closed')
  assert.deepEqual(read(db).records, sim.expected())
})

test('a half-open circuit lets only one request through', () => {
  let now = 0
  const breaker = new CircuitBreaker({ threshold: 1, cooldownMs: 10, now: () => now })
  breaker.failure()
  now = 10
  breaker.enter()
  assert.throws(() => breaker.enter(), CircuitOpenError)
})

test('a refused request is not retried and does not count against the server', async (t) => {
  const { sim, url } = await startSimulator(t, 1)
  sim.faults.push({ status: 403 })
  const client = testClient(url, { breaker: new CircuitBreaker({ threshold: 1 }) })
  await assert.rejects(client.list('candidate.list', {}), (error: ApiError) => error.code === 'http_403')
  assert.equal(sim.requests.length, 1)
  assert.equal(client.breaker.state, 'closed')
})

test('the API key is only sent over https, or to this machine', () => {
  assert.throws(() => new AshbyClient({ baseUrl: 'http://example.com' }), /https/)
})
