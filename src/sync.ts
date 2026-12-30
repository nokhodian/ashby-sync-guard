import { ApiError, type Page } from './client.ts'
import type { Mode, Store, SyncRecord } from './store.ts'

/** The incremental run cannot continue. Drop the token and the cursor, then run a full sync. */
const NEEDS_FULL_SYNC = new Set(['sync_token_expired', 'sync_token_invalid', 'incremental_sync_too_large'])
/** The position is lost, but the token is fine. Start the same sync again from page one. */
const NEEDS_FIRST_PAGE = new Set(['next_cursor_expired', 'cursor_invalid', 'invalid_next_cursor'])

export type FetchPage = (body: Record<string, unknown>) => Promise<Page>

export type SyncOptions = {
  /** Filters and inclusion settings, sent with every page. Changing them starts a full sync. */
  filters?: Record<string, unknown>
  limit?: number
  /** Run a full pass even if an incremental one is possible. This is what removes deleted records. */
  full?: boolean
  idOf?: (record: Record<string, unknown>) => unknown
}

export type SyncResult = {
  mode: Mode
  reason: string
  /** True if this call continued a run that an earlier process had left behind. */
  resumed: boolean
  /** Pages in the published pass, including those saved before a crash. */
  pages: number
  removed: number
  /** Error codes that made this call start over. */
  restarts: string[]
}

/** Runs one sync to its end. If it throws or the process dies, call it again to continue. */
export async function sync(
  store: Store,
  resource: string,
  fetchPage: FetchPage,
  options: SyncOptions = {},
): Promise<SyncResult> {
  const { filters = {}, limit = 100, full = false, idOf = (record) => record.id } = options
  const opened = store.openRun(resource, stableJson(filters), full)
  const restarts: string[] = []
  let run = opened.run

  for (;;) {
    let page: Page
    try {
      page = await fetchPage({
        ...filters,
        limit,
        ...(run.syncToken !== null && { syncToken: run.syncToken }),
        ...(run.cursor !== null && { cursor: run.cursor }),
      })
    } catch (error) {
      const code = error instanceof ApiError ? error.code : ''
      if (run.mode === 'incremental' && NEEDS_FULL_SYNC.has(code)) {
        run = store.restartRun(resource, run, 'full', code)
      } else if (run.cursor !== null && NEEDS_FIRST_PAGE.has(code) && !restarts.includes(code)) {
        run = store.restartRun(resource, run, run.mode, code)
      } else {
        throw error
      }
      restarts.push(code)
      continue
    }

    const records = page.results.map((record) => toRecord(record, idOf))
    if (page.nextCursor !== null) {
      run = store.commitPage(resource, run, records, page.nextCursor)
      continue
    }
    const { removed } = store.publish(resource, run, records, page.syncToken)
    return { mode: run.mode, reason: run.reason, resumed: opened.resumed, pages: run.pages + 1, removed, restarts }
  }
}

function toRecord(value: unknown, idOf: (record: Record<string, unknown>) => unknown): SyncRecord {
  const id = typeof value === 'object' && value !== null ? idOf(value as Record<string, unknown>) : undefined
  if (typeof id !== 'string' || id === '') throw new ApiError('unexpected_response', 'a record has no id')
  return { id, json: JSON.stringify(value) }
}

/** JSON with sorted top-level keys, so that key order does not look like a changed filter. */
function stableJson(value: Record<string, unknown>): string {
  return JSON.stringify(Object.fromEntries(Object.entries(value).sort(([a], [b]) => (a < b ? -1 : 1))))
}
