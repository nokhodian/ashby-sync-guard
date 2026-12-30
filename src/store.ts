import { randomUUID } from 'node:crypto'
import { closeSync, openSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'

export type Mode = 'full' | 'incremental'
export type SyncRecord = { id: string; json: string }

/** A sync in progress. It survives a crash, so the next process can continue it. */
export type Run = {
  id: string
  mode: Mode
  /** Why this run is full or incremental, for example `sync_token_expired`. */
  reason: string
  /** The token sent with every page of an incremental run. */
  syncToken: string | null
  /** The next page to ask for. Null means the first page. */
  cursor: string | null
  pages: number
}

export type Snapshot = { records: SyncRecord[]; syncToken: string | null }

export type CommitKind = 'begin' | 'page' | 'publish' | 'discard'

/**
 * Called around every commit. Tests use it to kill the process.
 * `half` fires inside a publish, when old rows are gone and new ones are not yet written.
 */
export type CommitHook = (when: 'half' | 'before' | 'after', kind: CommitKind) => void

export class ConcurrentSyncError extends Error {
  override name = 'ConcurrentSyncError'
}
export class RepeatedCursorError extends Error {
  override name = 'RepeatedCursorError'
}

const SCHEMA = `
  CREATE TABLE IF NOT EXISTS live    (resource TEXT, id TEXT, json TEXT NOT NULL, PRIMARY KEY (resource, id)) WITHOUT ROWID;
  CREATE TABLE IF NOT EXISTS staging (resource TEXT, id TEXT, json TEXT NOT NULL, PRIMARY KEY (resource, id)) WITHOUT ROWID;
  CREATE TABLE IF NOT EXISTS state   (resource TEXT PRIMARY KEY, filters TEXT NOT NULL, sync_token TEXT);
  CREATE TABLE IF NOT EXISTS seen_cursor (resource TEXT, cursor TEXT, PRIMARY KEY (resource, cursor)) WITHOUT ROWID;
  CREATE TABLE IF NOT EXISTS run (
    resource TEXT PRIMARY KEY, id TEXT NOT NULL, filters TEXT NOT NULL, mode TEXT NOT NULL, reason TEXT NOT NULL,
    sync_token TEXT, cursor TEXT, pages INTEGER NOT NULL
  );
`

/**
 * Readers only ever see `live`. Pages collect in `staging`, and one transaction
 * moves a finished pass to `live` together with its new sync token.
 */
export class Store {
  readonly #db: DatabaseSync
  readonly #hook: CommitHook

  constructor(path: string, options: { readOnly?: boolean; hook?: CommitHook } = {}) {
    this.#hook = options.hook ?? (() => {})
    const readOnly = options.readOnly ?? false
    // The data can be personal, so only the owner may read a newly created file.
    if (!readOnly) closeSync(openSync(path, 'a', 0o600))
    this.#db = new DatabaseSync(path, { readOnly, timeout: 5000 })
    if (!readOnly) this.#db.exec(`PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; ${SCHEMA}`)
  }

  close(): void {
    this.#db.close()
  }

  /** The published records and the token that belongs to them, read in one transaction. */
  snapshot(resource: string): Snapshot {
    this.#db.exec('BEGIN')
    try {
      const records = this.#db.prepare('SELECT id, json FROM live WHERE resource = ? ORDER BY id').all(resource)
      const state = this.#db.prepare('SELECT sync_token FROM state WHERE resource = ?').get(resource)
      return {
        records: records.map((row) => ({ id: String(row.id), json: String(row.json) })),
        syncToken: (state?.sync_token as string | null | undefined) ?? null,
      }
    } finally {
      this.#db.exec('COMMIT')
    }
  }

  savedRun(resource: string): Run | null {
    const row = this.#db
      .prepare('SELECT id, mode, reason, sync_token, cursor, pages FROM run WHERE resource = ?')
      .get(resource)
    if (!row) return null
    return {
      id: String(row.id),
      mode: row.mode as Mode,
      reason: String(row.reason),
      syncToken: row.sync_token as string | null,
      cursor: row.cursor as string | null,
      pages: Number(row.pages),
    }
  }

  /** Continues the saved run if it still fits the request, else starts a new one. */
  openRun(resource: string, filters: string, forceFull: boolean): { run: Run; resumed: boolean } {
    const saved = this.savedRun(resource)
    if (saved && this.#filtersOf('run', resource) === filters && !(forceFull && saved.mode === 'incremental')) {
      return { run: saved, resumed: true }
    }
    const { syncToken } = this.snapshot(resource)
    const sameFilters = this.#filtersOf('state', resource) === filters
    const run =
      syncToken !== null && sameFilters && !forceFull
        ? newRun('incremental', 'sync token stored', syncToken)
        : newRun('full', forceFull ? 'requested' : sameFilters ? 'no sync token' : 'first sync with these filters', null)
    this.#commit('begin', () => this.#replaceRun(resource, filters, run))
    return { run, resumed: false }
  }

  /** Drops the run's cursor and staged pages, and starts again from the first page. Live data stays. */
  restartRun(resource: string, run: Run, mode: Mode, reason: string): Run {
    const next = newRun(mode, reason, mode === 'incremental' ? run.syncToken : null)
    this.#commit('begin', () => {
      this.#assertCurrent(resource, run)
      this.#replaceRun(resource, this.#filtersOf('run', resource)!, next)
    })
    return next
  }

  /** Saves one page and the cursor of the next page in one transaction. */
  commitPage(resource: string, run: Run, records: SyncRecord[], nextCursor: string): Run {
    const seen = this.#db.prepare('SELECT 1 FROM seen_cursor WHERE resource = ? AND cursor = ?').get(resource, nextCursor)
    if (seen) {
      // Keeping the run would make every later sync fail at the same place.
      this.#commit('discard', () => {
        this.#assertCurrent(resource, run)
        this.#clearRun(resource)
      })
      throw new RepeatedCursorError(`${resource}: the server returned a cursor it had already returned; the run was discarded`)
    }
    this.#commit('page', () => {
      this.#assertCurrent(resource, run)
      this.#stage(resource, records)
      this.#db.prepare('INSERT INTO seen_cursor VALUES (?, ?)').run(resource, nextCursor)
      this.#db.prepare('UPDATE run SET cursor = ?, pages = pages + 1 WHERE resource = ?').run(nextCursor, resource)
    })
    return { ...run, cursor: nextCursor, pages: run.pages + 1 }
  }

  /**
   * Saves the last page and publishes the pass in one transaction.
   * Only a full pass proves that a record is gone, so only a full pass removes rows.
   */
  publish(resource: string, run: Run, records: SyncRecord[], syncToken: string | null): { removed: number } {
    let removed = 0
    this.#commit('publish', () => {
      this.#assertCurrent(resource, run)
      this.#stage(resource, records)
      if (run.mode === 'full') {
        const result = this.#db
          .prepare('DELETE FROM live WHERE resource = ? AND id NOT IN (SELECT id FROM staging WHERE resource = ?)')
          .run(resource, resource)
        removed = Number(result.changes)
      }
      this.#hook('half', 'publish')
      this.#db.prepare('INSERT OR REPLACE INTO live SELECT * FROM staging WHERE resource = ?').run(resource)
      this.#db
        .prepare('INSERT OR REPLACE INTO state VALUES (?, ?, ?)')
        .run(resource, this.#filtersOf('run', resource), syncToken)
      this.#clearRun(resource)
    })
    return { removed }
  }

  #commit(kind: CommitKind, work: () => void): void {
    this.#db.exec('BEGIN IMMEDIATE')
    try {
      work()
      this.#hook('before', kind)
      this.#db.exec('COMMIT')
    } catch (error) {
      if (this.#db.isTransaction) this.#db.exec('ROLLBACK')
      throw error
    }
    this.#hook('after', kind)
  }

  /** Refuses a write if another process has moved this run since we read it. */
  #assertCurrent(resource: string, run: Run): void {
    const saved = this.savedRun(resource)
    if (saved?.id !== run.id || saved.pages !== run.pages) {
      throw new ConcurrentSyncError(`${resource}: another sync is writing to this database`)
    }
  }

  #stage(resource: string, records: SyncRecord[]): void {
    const insert = this.#db.prepare('INSERT OR REPLACE INTO staging VALUES (?, ?, ?)')
    for (const { id, json } of records) insert.run(resource, id, json)
  }

  #replaceRun(resource: string, filters: string, run: Run): void {
    this.#clearRun(resource)
    this.#db
      .prepare('INSERT INTO run VALUES (?, ?, ?, ?, ?, ?, ?, ?)')
      .run(resource, run.id, filters, run.mode, run.reason, run.syncToken, run.cursor, run.pages)
  }

  #clearRun(resource: string): void {
    for (const table of ['staging', 'seen_cursor', 'run']) {
      this.#db.prepare(`DELETE FROM ${table} WHERE resource = ?`).run(resource)
    }
  }

  #filtersOf(table: 'run' | 'state', resource: string): string | null {
    const row = this.#db.prepare(`SELECT filters FROM ${table} WHERE resource = ?`).get(resource)
    return row ? String(row.filters) : null
  }
}

function newRun(mode: Mode, reason: string, syncToken: string | null): Run {
  return { id: randomUUID(), mode, reason, syncToken, cursor: null, pages: 0 }
}
