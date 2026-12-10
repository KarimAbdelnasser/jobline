# Jobline

A durable Postgres job queue with leases, backoff and a dead-letter queue.

**Live demo:** https://jobline-queue.vercel.app/

## What it does

- Enqueues jobs and hands them to workers with a lease, so two workers cannot take the same job.
- Retries with exponential backoff, tracking every attempt.
- Moves a job to the dead-letter queue after the last attempt, with the reason.
- Reports queue depth, in-flight jobs and retry counts to the console.

## Stack

- Node.js 18+ and Postgres (`pg`), deployed as a Vercel function in `api/index.js`.
- Vanilla JavaScript console in `public/`, no framework and no build step.

## Run it locally

```bash
git clone <this repo>
cd jobline
npm install
export DATABASE_URL=postgres://user:pass@host/db
node dev.js            # http://localhost:3000
```

The API creates its tables on first request and seeds demo jobs.

## API

```
POST /api/jobs            { type, payload }     enqueue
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

No automated suite in this repo yet. Verified through the worker ticks and the console: repeated ticks drain the queue one job at a time, a job configured to fail retries with increasing delays and lands in the dead-letter list with its reason.

## Notes

- The demo reset route reseeds, so the console always has something to show.
