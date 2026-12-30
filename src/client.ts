/** The server answered and refused the request. Sending it again would not help. */
export class ApiError extends Error {
  override name = 'ApiError'
  readonly code: string
  constructor(code: string, message: string) {
    super(`${code}: ${message}`)
    this.code = code
  }
}

/** A network error, a timeout, a 429, a 5xx or an unreadable body. */
export class TransientError extends Error {
  override name = 'TransientError'
  readonly retryAfterMs: number
  constructor(message: string, retryAfterMs = 0, options?: ErrorOptions) {
    super(message, options)
    this.retryAfterMs = retryAfterMs
  }
}

/** Recent requests kept failing, so this one was not sent. */
export class CircuitOpenError extends Error {
  override name = 'CircuitOpenError'
}

export type Page = {
  results: unknown[]
  /** Null on the last page. */
  nextCursor: string | null
  /** Set on the last page, if the endpoint supports incremental sync. */
  syncToken: string | null
}

/** Closed, then open after `threshold` failures in a row, then one trial request after `cooldownMs`. */
export class CircuitBreaker {
  readonly #threshold: number
  readonly #cooldownMs: number
  readonly #now: () => number
  #failures = 0
  #openUntil: number | null = null
  #probing = false

  constructor(options: { threshold?: number; cooldownMs?: number; now?: () => number } = {}) {
    this.#threshold = options.threshold ?? 5
    this.#cooldownMs = options.cooldownMs ?? 30_000
    this.#now = options.now ?? Date.now
  }

  get state(): 'closed' | 'open' | 'half-open' {
    if (this.#openUntil === null) return 'closed'
    return this.#now() < this.#openUntil ? 'open' : 'half-open'
  }

  /** Call before a request. Throws if the request must not be sent. */
  enter(): void {
    const state = this.state
    if (state === 'open') throw new CircuitOpenError(`circuit open for another ${this.#openUntil! - this.#now()} ms`)
    if (state === 'half-open') {
      if (this.#probing) throw new CircuitOpenError('circuit half-open, a trial request is running')
      this.#probing = true
    }
  }

  success(): void {
    this.#failures = 0
    this.#openUntil = null
    this.#probing = false
  }

  /** `waitMs` is a wait the server asked for that is too long to sit through. */
  failure(waitMs = 0): void {
    this.#failures += 1
    if (this.#probing || waitMs > 0 || this.#failures >= this.#threshold) {
      this.#openUntil = this.#now() + Math.max(waitMs, this.#cooldownMs)
    }
    this.#probing = false
  }
}

export type ClientOptions = {
  baseUrl?: string
  apiKey?: string
  maxAttempts?: number
  baseDelayMs?: number
  maxDelayMs?: number
  timeoutMs?: number
  breaker?: CircuitBreaker
  sleep?: (ms: number) => Promise<void>
  random?: () => number
}

export class AshbyClient {
  readonly breaker: CircuitBreaker
  readonly #baseUrl: string
  readonly #apiKey: string
  readonly #maxAttempts: number
  readonly #baseDelayMs: number
  readonly #maxDelayMs: number
  readonly #timeoutMs: number
  readonly #sleep: (ms: number) => Promise<void>
  readonly #random: () => number

  constructor(options: ClientOptions = {}) {
    const url = new URL(options.baseUrl ?? 'https://api.ashbyhq.com')
    if (url.protocol !== 'https:' && !['127.0.0.1', 'localhost'].includes(url.hostname)) {
      throw new Error('baseUrl must use https, because the API key is sent with every request')
    }
    this.#baseUrl = url.origin
    this.#apiKey = options.apiKey ?? ''
    this.#maxAttempts = options.maxAttempts ?? 4
    this.#baseDelayMs = options.baseDelayMs ?? 500
    this.#maxDelayMs = options.maxDelayMs ?? 30_000
    this.#timeoutMs = options.timeoutMs ?? 30_000
    this.breaker = options.breaker ?? new CircuitBreaker()
    this.#sleep = options.sleep ?? ((ms) => new Promise((resolve) => setTimeout(resolve, ms)))
    this.#random = options.random ?? Math.random
  }

  /** One page of a list endpoint, for example `candidate.list`. */
  async list(endpoint: string, body: Record<string, unknown>): Promise<Page> {
    return parsePage(
      await this.#request(`/${endpoint}`, {
        method: 'POST',
        headers: {
          Accept: 'application/json; version=1',
          'Content-Type': 'application/json',
          Authorization: `Basic ${Buffer.from(`${this.#apiKey}:`).toString('base64')}`,
        },
        body: JSON.stringify(body),
      }),
    )
  }

  /** The public job board: a single response without key, cursor or sync token. */
  async jobBoard(name: string): Promise<Page> {
    const body = await this.#request(`/posting-api/job-board/${encodeURIComponent(name)}`, {})
    if (!Array.isArray(body.jobs)) throw new ApiError('unexpected_response', 'no jobs array')
    return { results: body.jobs, nextCursor: null, syncToken: null }
  }

  async #request(path: string, init: RequestInit): Promise<Record<string, unknown>> {
    for (let attempt = 1; ; attempt++) {
      this.breaker.enter()
      try {
        const body = await this.#send(path, init)
        this.breaker.success()
        return body
      } catch (error) {
        if (!(error instanceof TransientError)) {
          this.breaker.success() // The server is up. It only refused this request.
          throw error
        }
        const tooLong = error.retryAfterMs > this.#maxDelayMs
        this.breaker.failure(tooLong ? error.retryAfterMs : 0)
        if (attempt >= this.#maxAttempts || this.breaker.state === 'open') throw error
        const backoff = this.#random() * Math.min(this.#maxDelayMs, this.#baseDelayMs * 2 ** (attempt - 1))
        await this.#sleep(Math.max(error.retryAfterMs, backoff))
      }
    }
  }

  async #send(path: string, init: RequestInit): Promise<Record<string, unknown>> {
    let response: Response
    let text: string
    try {
      response = await fetch(this.#baseUrl + path, {
        ...init,
        redirect: 'error',
        signal: AbortSignal.timeout(this.#timeoutMs),
      })
      text = await response.text()
    } catch (cause) {
      throw new TransientError(`request failed: ${(cause as Error).message}`, 0, { cause })
    }
    if (response.status === 429 || response.status >= 500) {
      throw new TransientError(`HTTP ${response.status}`, retryAfterMs(response.headers.get('retry-after')))
    }
    const body = parseObject(text)
    // Ashby answers most client errors with HTTP 200 and success: false, so the body decides.
    if (body?.success === false) throw toApiError(body)
    if (!response.ok) throw new ApiError(`http_${response.status}`, 'request refused')
    if (!body) throw new TransientError('the response was not a JSON object')
    return body
  }
}

/**
 * Ashby documents three error shapes:
 *   errors: [{ code, message }]                      incremental_sync_too_large
 *   errors: ["code"], errorInfo: { code, message }   sync_token_expired, next_cursor_expired
 *   errorInfo: { code, message }                     the general form
 */
export function toApiError(body: Record<string, unknown>): ApiError {
  const first: unknown = Array.isArray(body.errors) ? body.errors[0] : undefined
  const info = (body.errorInfo ?? (typeof first === 'object' ? first : null) ?? {}) as { code?: unknown; message?: unknown }
  const code = info.code ?? (typeof first === 'string' ? first : 'unknown_error')
  return new ApiError(String(code), String(info.message ?? 'no message'))
}

function parsePage(body: Record<string, unknown>): Page {
  const { results, moreDataAvailable, nextCursor, syncToken } = body
  const valid =
    Array.isArray(results) &&
    typeof moreDataAvailable === 'boolean' &&
    (!moreDataAvailable || (typeof nextCursor === 'string' && nextCursor !== ''))
  // Never guess here: a page wrongly read as the last one would remove live records.
  if (!valid) throw new ApiError('unexpected_response', 'not a list page as documented')
  return {
    results,
    nextCursor: moreDataAvailable ? (nextCursor as string) : null,
    syncToken: !moreDataAvailable && typeof syncToken === 'string' ? syncToken : null,
  }
}

function parseObject(text: string): Record<string, unknown> | null {
  try {
    const value: unknown = JSON.parse(text)
    return typeof value === 'object' && value !== null && !Array.isArray(value) ? (value as Record<string, unknown>) : null
  } catch {
    return null
  }
}

/** The header holds seconds or an HTTP date. */
function retryAfterMs(header: string | null): number {
  if (!header) return 0
  const ms = /^\d+$/.test(header) ? Number(header) * 1000 : Date.parse(header) - Date.now()
  return Number.isFinite(ms) ? Math.max(0, ms) : 0
}
