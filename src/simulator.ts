import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http'
import type { AddressInfo } from 'node:net'

/**
 * SIMULATED. This is not Ashby. It copies the paging, token, cursor and error
 * behaviour described in Ashby's public docs, with made-up records and a fake clock.
 * The contents of its tokens and cursors are an invention; Ashby's are opaque.
 */

type SimRecord = { id: string; name: string; changedAt: number }
type Token = { since: number; issued: number }
type Cursor = { afterId: string; page: number; startSeq: number; started: number }
export type Fault = { status: number; retryAfter?: string } | 'drop' | 'garbage' | 'hang'

const DAY = 86_400_000
const VALID_FOR = 14 * DAY

export class Simulator {
  /** Requests as received, for assertions. */
  readonly requests: Record<string, unknown>[] = []
  /** Each entry breaks one request, in order. */
  readonly faults: Fault[] = []
  /** Request numbers, counted from 1, whose page is sent again under a new cursor. */
  readonly repeatPageAt = new Set<number>()
  /** Request numbers that get an empty page although more data exists. */
  readonly emptyPageAt = new Set<number>()
  /** Return the cursor that was sent, forever. */
  stuckCursor = false
  /** Called before each request is answered. */
  onRequest: (count: number) => void = () => {}
  maxIncrementalPages = 100

  readonly #records = new Map<string, SimRecord>()
  readonly #server: Server
  #seq = 0
  #clock = 0

  constructor() {
    this.#server = createServer((request, response) => void this.#handle(request, response))
  }

  async start(): Promise<string> {
    await new Promise<void>((resolve) => this.#server.listen(0, '127.0.0.1', resolve))
    return `http://127.0.0.1:${(this.#server.address() as AddressInfo).port}`
  }

  async stop(): Promise<void> {
    this.#server.closeAllConnections()
    await new Promise((resolve) => this.#server.close(resolve))
  }

  /** Creates or changes a record. */
  put(id: string, name: string): void {
    this.#records.set(id, { id, name, changedAt: ++this.#seq })
  }

  /** The docs do not say how incremental syncs report a deletion. Here they do not. */
  delete(id: string): void {
    this.#records.delete(id)
  }

  advanceDays(days: number): void {
    this.#clock += days * DAY
  }

  /** What a correct copy must contain, in the store's form. */
  expected(): { id: string; json: string }[] {
    return this.#sorted().map((record) => ({ id: record.id, json: JSON.stringify(publicFields(record)) }))
  }

  #sorted(): SimRecord[] {
    return [...this.#records.values()].sort((a, b) => (a.id < b.id ? -1 : 1))
  }

  async #handle(request: IncomingMessage, response: ServerResponse): Promise<void> {
    let text = ''
    for await (const chunk of request) text += chunk
    const body = JSON.parse(text || '{}') as Record<string, unknown>
    this.requests.push(body)
    this.onRequest(this.requests.length)

    const fault = this.faults.shift()
    if (fault === 'hang') return
    if (fault === 'drop') return void request.socket.destroy()
    if (fault === 'garbage') return void response.end('<html>bad gateway</html>')
    if (fault) {
      response.writeHead(fault.status, fault.retryAfter ? { 'Retry-After': fault.retryAfter } : {})
      return void response.end()
    }
    if (!request.headers.authorization?.startsWith('Basic ')) {
      response.writeHead(401)
      return void response.end()
    }
    // Documented: "What would be 4XX errors will return 200 with success being false."
    response.setHeader('Content-Type', 'application/json')
    response.end(JSON.stringify(this.#list(body)))
  }

  #list(body: Record<string, unknown>): object {
    const limit = Number(body.limit ?? 100)
    const token = body.syncToken === undefined ? null : decode<Token>(body.syncToken)
    if (token === undefined) return codeError('sync_token_invalid', 'The syncToken is invalid.')
    if (token && this.#clock - token.issued > VALID_FOR) {
      return codeError('sync_token_expired', 'The syncToken has expired.')
    }

    const sent = body.cursor === undefined ? null : decode<Cursor>(body.cursor)
    if (sent === undefined) return codeError('cursor_invalid', 'The cursor is invalid.')
    if (sent && this.#clock - sent.started > VALID_FOR) {
      return codeError('next_cursor_expired', 'The cursor has expired.')
    }
    const cursor = sent ?? { afterId: '', page: 1, startSeq: this.#seq, started: this.#clock }

    if (token && cursor.page > this.maxIncrementalPages) {
      const message = 'Too many pages for incremental sync.'
      return { success: false, errors: [{ code: 'incremental_sync_too_large', message }] }
    }

    // The cursor is a position of its own. Sent without its token, it still skips what came before.
    const since = token?.since ?? 0
    const rest = this.#sorted().filter((record) => record.id > cursor.afterId && record.changedAt > since)
    const results = this.emptyPageAt.has(this.requests.length) ? [] : rest.slice(0, limit)
    const repeat = this.repeatPageAt.has(this.requests.length)
    const more = this.stuckCursor || repeat || results.length < rest.length
    if (!more) {
      const next: Token = { since: cursor.startSeq, issued: this.#clock }
      return { success: true, results: results.map(publicFields), moreDataAvailable: false, syncToken: encode(next) }
    }
    const afterId = repeat ? cursor.afterId : (results.at(-1)?.id ?? cursor.afterId)
    const next: Cursor = { ...cursor, afterId, page: cursor.page + 1 }
    return {
      success: true,
      results: results.map(publicFields),
      moreDataAvailable: true,
      nextCursor: this.stuckCursor && sent ? body.cursor : encode(next),
      ...(token && { syncToken: body.syncToken }),
    }
  }
}

function publicFields({ id, name }: SimRecord): object {
  return { id, name }
}

/** The shape documented for expired tokens and cursors. */
function codeError(code: string, message: string): object {
  return { success: false, errors: [code], errorInfo: { code, message } }
}

function encode(value: Token | Cursor): string {
  return Buffer.from(JSON.stringify(value)).toString('base64url')
}

/** Undefined means unreadable. */
function decode<T>(value: unknown): T | undefined {
  try {
    return JSON.parse(Buffer.from(String(value), 'base64url').toString()) as T
  } catch {
    return undefined
  }
}
