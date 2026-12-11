# Jobline

A durable Postgres job queue with leases, backoff and a dead-letter queue.

**Live demo:** https://jobline-queue.vercel.app/

## What it does

- Enqueues jobs and hands them to workers with a lease, so two workers cannot take the same job.
- Retries with exponential backoff, tracking every attempt.
- Moves a job to the dead-letter queue after the last attempt, with the reason.
- Reports queue depth, in-flight jobs and retry counts to the console.

## Stack

- TypeScript on Node.js 18+, Postgres (`pg`), deployed as a Vercel function in `api/index.ts`.
- `src/queue.ts` holds the queue (enqueue, tick, backoff, replay, crash), `src/handler.ts` the routes, `src/db.ts` the pool, schema and seed.
- Jest with ts-jest for tests, GitHub Actions for CI.
- Vanilla JavaScript console in `public/`, no framework and no build step.

## Run it locally

```bash
git clone <this repo>
cd jobline
npm install
export DATABASE_URL=postgres://user:pass@host/db
npm run dev            # http://localhost:3000
```

The API creates its tables on first request and seeds demo jobs. TLS is used for hosted databases and skipped for `localhost` or `sslmode=disable`.

## API

```
POST /api/jobs            { type, payload, queue?, idempotency_key?, max_attempts? }   enqueue
GET  /api/jobs?status=    queued, running, retrying, dead
POST /api/worker/tick     claim and run one job, returns what happened
GET  /api/stats           depth, in-flight and retry counts
POST /api/demo/reset      reset the demo
```

```bash
curl -s -X POST localhost:3000/api/worker/tick
# { claimed: 1, status: "done" } or a retry with the next attempt time
```

## Architecture

`jobs` holds the queue, `job_attempts` the history of every run, `job_events` the state changes. A worker claims work with `select ... for update skip locked` inside a transaction, which is what lets several workers run at once without colliding. A lease has an expiry, so a worker that dies mid-job does not strand it: the next tick reclaims it after the lease lapses. Backoff is computed from the attempt count, and the final failure moves the row to `dead`.

## Tests and verification

```bash
npm run typecheck
export TEST_DATABASE_URL=postgres://user:pass@localhost:5432/jobline_test
npm test
```

Database tests read `TEST_DATABASE_URL` only, never `DATABASE_URL`, and empty the queue before each test, so never point it at a database you care about. Without it they are skipped. They run against a real Postgres:

- **Claiming**: while another connection holds the row locks on three jobs, a tick takes the other seven and does not wait; the three are claimed once released. With a plain `FOR UPDATE`, or no lock, this test fails. Six concurrent workers over thirty jobs claim each exactly once.
- **Retries**: a job failing twice retries after 2 s then 4 s and succeeds on the third attempt, with every attempt recorded; a job that is not due is not claimed.
- **Dead letters**: after `max_attempts` the job is dead with its last error, is never claimed again, and can be replayed as a new linked job.
- **Leases**: a running job inside its lease is left alone; once its worker dies and the lease lapses, the next tick reclaims it.
- **Idempotency keys**: a repeated key returns the first job, eight concurrent submissions create one, and keys are scoped per queue.
- **HTTP**: enqueue, deduplicate, tick, job detail, stats and validation through a real server.

CI (`.github/workflows/ci.yml`) runs the type check and the full suite against a Postgres 16 service on every push.

## Notes

- The demo reset route reseeds, so the console always has something to show.
