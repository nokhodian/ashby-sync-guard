# ashby-sync-guard

Copies [Ashby](https://www.ashbyhq.com) list endpoints into a local SQLite file, and survives crashes, expired sync tokens and refused syncs without showing a half-replaced dataset.

A small TypeScript library and CLI with no runtime dependencies. A prototype built with AI coding agents. Not affiliated with Ashby. **It was tested against a simulated server, never against a real Ashby account.**

## The problem

Ashby's guide [Pagination and Incremental Synchronization](https://developers.ashbyhq.com/docs/pagination-and-incremental-sync) gives each client a `cursor` to get through the pages and a `syncToken` to fetch only changes next time. The client has to handle what goes wrong:

| Documented behaviour | What a simple client gets wrong | What this one does |
|---|---|---|
| Tokens last 14 days, then `sync_token_expired`. "Drop the `cursor` as well as the `syncToken`" | Keeps the cursor and "skips every record before it" | Drops both and starts a full sync |
| More than 100 pages of changes: `incremental_sync_too_large` ([guide](https://developers.ashbyhq.com/docs/pagination-and-incremental-sync), [changelog](https://developers.ashbyhq.com/changelog/2026-05-14-reject-deep-pagination-on-incremental-sync)) | Fails on every later sync | Drops the token and starts a full sync |
| Cursors last 14 days: `next_cursor_expired`, `cursor_invalid`, `invalid_next_cursor` | Cannot continue after a long stop | Starts the same sync again from page one |
| Pages can be empty while `moreDataAvailable` is `true` | Stops early | Continues until `moreDataAvailable` is `false` |
| Filters must stay the same across requests | Mixes two datasets | Changed filters start a full sync |
| Most client errors arrive as [HTTP 200 with `success: false`](https://developers.ashbyhq.com/reference/responses), in three JSON shapes | Reads an error as an empty page | Checks the body first, reads all three shapes |

## Run it

Needs Node 22.18 or later. It uses the built-in `node:sqlite`, which Node 22 still marks as experimental, and network access for the install.

```sh
npm ci
npm run typecheck
npm test
npm run demo
```

The demo runs the failure cases against the simulated server. Its output is saved in [`demo/output.txt`](demo/output.txt).

A second demo is live and read-only. It copies Ashby's own [public job board](https://developers.ashbyhq.com/docs/public-job-posting-api) and needs no key:

```sh
npm run demo:job-board
```

That API is one response without a cursor or a token, so it only shows the publish step, not the resume or the fallback.

With a real key (not tested, see above):

```sh
export ASHBY_API_KEY=...
npm run cli -- sync --db ashby.db candidate job
npm run cli -- status --db ashby.db candidate job
npm run cli -- sync --db ashby.db --full candidate
```

The first command also continues a sync that was interrupted.

## How it works

1. **Each page is saved in one transaction with the cursor of the next page.** After a crash, the next process continues from there. At most the request that was in flight is sent again.
2. **Pages collect in a staging table.** Readers only see the live table.
3. **The last page publishes everything in one transaction:** live rows, the new token, and the end of the run. A reader sees the old dataset or the new one.
4. **Only a complete full pass removes rows.** An unfinished pass, or an incremental one, proves nothing about a missing record.
5. **A fallback keeps the old live data** until the new full pass is complete.

Requests that fail with a network error, a timeout, a 429, a 5xx or an unreadable body are retried up to 4 times, with exponential backoff and random jitter. `Retry-After` is respected if the server sends it. After 5 failures in a row the circuit breaker opens: nothing is sent for 30 seconds, then one trial request decides.

If the server returns a cursor it has already returned, the run is discarded instead of looping. If two syncs write to one database, the slower one is refused.

## What the tests cover

- **Crashes.** A child process is killed with `SIGKILL` before and after every commit, and halfway through the publish. This is done in a first full sync, an incremental sync, both fallbacks, a restart after an expired cursor, and a run that is discarded because of a repeated cursor. Each time the records and the token must equal those of an uninterrupted run, and a reader must never see a mix.
- **Tokens and cursors.** Expiry before and in the middle of a sync, the refusal at 100 pages, an expired cursor, and the codes for an invalid token or cursor.
- **Pages.** A page delivered twice, an empty page, a repeated cursor.
- **A failing server.** 500, 503, 429, dropped connections, no answer, a body that is not JSON, and the breaker opening, probing and closing.
- **Stale records.** They stay after an incremental sync and an unfinished full pass, and go after a complete one.

## What is simulated

[`src/simulator.ts`](src/simulator.ts) is a local HTTP server with made-up records and a fake clock. It copies the documented paging, token and cursor lifetimes, page limit and error shapes. These parts are my assumptions, not documentation:

- The content of tokens and cursors. Ashby's are opaque, and this client never looks inside.
- Deleted records are left out of incremental syncs without a notice.
- A new token covers everything since its sync started.
- The failures of the server, such as 503 and `Retry-After`. The pages I read do not describe rate limits.

The process kills are real.

## Open points and limits

- **Deletions.** The guide does not say how an incremental sync reports a deleted record. Until that is known, run `--full` regularly. Ashby also has [webhooks](https://developers.ashbyhq.com/docs/setting-up-webhooks) for some deletions; they are not used here.
- **Changes that an incremental sync may miss.** Ashby says that category-only edits of candidate files [are not guaranteed to appear](https://developers.ashbyhq.com/reference/candidatelist). A full pass is the answer here too.
- **Changes during a full pass.** They are only caught if the token returned at the end covers them. The guide does not say so.
- **One database per Ashby account.** The file does not record which account it belongs to.
- **The breaker lives in memory.** Each new process starts with a closed one.
- **Power loss** is not tested. The tests kill the process, not the machine.
- **Personal data.** Records are stored as unencrypted JSON. The file is readable by its owner only.
- **Memory and scale.** Not measured. A reader loads all records of a resource at once.

## Licence

MIT
