import { db, rid } from './db';

export type JobStatus = 'queued' | 'running' | 'retrying' | 'succeeded' | 'dead';

export interface Job {
  id: string;
  queue: string;
  type: string;
  payload: Record<string, unknown>;
  idempotency_key: string | null;
  status: JobStatus;
  attempts: number;
  max_attempts: number;
  next_attempt_at: Date;
  lease_expires_at: Date | null;
  last_error: string | null;
  result: unknown;
  replay_of: string | null;
}

export type TickResult =
  | { id: string; status: 'succeeded'; attempt: number }
  | { id: string; status: 'dead'; attempt: number }
  | { id: string; status: 'retrying'; attempt: number; retry_in: number };

/** Seconds before the next attempt: 2, 4, 8, 16, 32, then 60 from there on. */
export const backoff = (attempt: number): number => Math.min(60, Math.pow(2, attempt));

/** A lease lasts this long; a worker that dies holding it loses the job after it lapses. */
export const LEASE_SECONDS = 20;

export function clampInt(v: unknown, min: number, max: number, dflt: number): number {
  const n = parseInt(String(v), 10);
  return Number.isNaN(n) ? dflt : Math.min(max, Math.max(min, n));
}

/** Simulated work with deterministic failures, so retries and dead letters can be shown. */
export async function runHandler(job: Pick<Job, 'type' | 'payload' | 'attempts'>): Promise<unknown> {
  const p = job.payload || {};
  await new Promise((r) => setTimeout(r, 30 + Math.floor(Math.random() * 90)));
  if (job.type === 'report.generate') throw new Error('upstream report service returned 503');
  if (job.type === 'email.send') {
    const failTimes = Number(p.fail_times || 0);
    if (job.attempts <= failTimes) throw new Error('SMTP connection reset by peer (attempt ' + job.attempts + ')');
    return { delivered: true, to: p.to, template: p.template || 'default' };
  }
  if (job.type === 'webhook.deliver') return { delivered: true, url: p.url, status: 200 };
  if (job.type === 'noop') return { ok: true, note: p.note || null };
  throw new Error('unknown job type: ' + job.type);
}

export interface EnqueueInput {
  type: string;
  payload?: unknown;
  queue?: unknown;
  idempotency_key?: unknown;
  max_attempts?: unknown;
}

/**
 * Add a job. With an idempotency key, a second submission in the same queue
 * returns the first job instead of creating another; the unique index
 * decides, so concurrent submissions cannot both get in.
 */
export async function enqueue(input: EnqueueInput): Promise<{ job: Job; deduplicated: boolean }> {
  const id = rid('job');
  const queue = input.queue ? String(input.queue).slice(0, 40) : 'default';
  const max = clampInt(input.max_attempts, 1, 10, 5);
  const key = input.idempotency_key ? String(input.idempotency_key).slice(0, 80) : null;
  try {
    const r = await db().query<Job>(
      `insert into jobs (id,queue,type,payload,idempotency_key,max_attempts) values ($1,$2,$3,$4,$5,$6) returning *`,
      [id, queue, String(input.type).slice(0, 40), JSON.stringify(input.payload || {}), key, max]);
    await db().query(`insert into job_events (job_id,kind,detail) values ($1,'created',$2)`, [id, key ? 'submitted with idempotency key ' + key : 'submitted']);
    return { job: r.rows[0], deduplicated: false };
  } catch (e) {
    if (String((e as { code?: unknown }).code) === '23505') {
      const r = await db().query<Job>('select * from jobs where queue=$1 and idempotency_key=$2', [queue, key]);
      return { job: r.rows[0], deduplicated: true };
    }
    throw e;
  }
}

/**
 * One worker pass: claim up to `limit` due jobs and run them. Claiming is a
 * single statement, FOR UPDATE SKIP LOCKED, so concurrent workers each take
 * different rows; a running job whose lease lapsed is due again.
 */
export async function tick(limit?: unknown): Promise<TickResult[]> {
  const c = db();
  const claimed = await c.query<Job>(
    `with picked as (
       select id from jobs
       where (status in ('queued','retrying') and next_attempt_at <= now())
          or (status = 'running' and lease_expires_at < now())
       order by next_attempt_at asc
       limit $1
       for update skip locked
     )
     update jobs j
        set status = 'running',
            attempts = j.attempts + 1,
            lease_expires_at = now() + ($2 || ' seconds')::interval,
            updated_at = now()
       from picked
      where j.id = picked.id
      returning j.*`, [clampInt(limit, 1, 25, 5), String(LEASE_SECONDS)]);
  const out: TickResult[] = [];
  for (const job of claimed.rows) {
    const started = Date.now();
    let result: unknown = null; let error: string | null = null;
    try { result = await runHandler(job); } catch (e) { error = String((e as Error).message || e); }
    const ms = Date.now() - started;
    if (error === null) {
      await c.query(`update jobs set status='succeeded', result=$2, last_error=null, finished_at=now(), updated_at=now(), lease_expires_at=null where id=$1`, [job.id, JSON.stringify(result)]);
      await c.query(`insert into job_attempts (job_id,attempt,outcome,duration_ms,finished_at) values ($1,$2,'succeeded',$3,now())`, [job.id, job.attempts, ms]);
      await c.query(`insert into job_events (job_id,kind,detail) values ($1,'succeeded',$2)`, [job.id, 'attempt ' + job.attempts + ' succeeded in ' + ms + 'ms']);
      out.push({ id: job.id, status: 'succeeded', attempt: job.attempts });
    } else if (job.attempts >= job.max_attempts) {
      await c.query(`update jobs set status='dead', last_error=$2, finished_at=now(), updated_at=now(), lease_expires_at=null where id=$1`, [job.id, error]);
      await c.query(`insert into job_attempts (job_id,attempt,outcome,error,duration_ms,finished_at) values ($1,$2,'failed',$3,$4,now())`, [job.id, job.attempts, error, ms]);
      await c.query(`insert into job_events (job_id,kind,detail) values ($1,'dead',$2)`, [job.id, 'attempt ' + job.attempts + ' of ' + job.max_attempts + ' failed, moved to dead letter']);
      out.push({ id: job.id, status: 'dead', attempt: job.attempts });
    } else {
      const delay = backoff(job.attempts);
      await c.query(`update jobs set status='retrying', last_error=$2, next_attempt_at = now() + ($3 || ' seconds')::interval, updated_at=now(), lease_expires_at=null where id=$1`, [job.id, error, String(delay)]);
      await c.query(`insert into job_attempts (job_id,attempt,outcome,error,duration_ms,finished_at) values ($1,$2,'failed',$3,$4,now())`, [job.id, job.attempts, error, ms]);
      await c.query(`insert into job_events (job_id,kind,detail) values ($1,'retry',$2)`, [job.id, 'attempt ' + job.attempts + ' failed, next attempt in ' + delay + 's']);
      out.push({ id: job.id, status: 'retrying', attempt: job.attempts, retry_in: delay });
    }
  }
  return out;
}

export async function getJob(id: string): Promise<Job | null> {
  const j = await db().query<Job>('select * from jobs where id=$1', [id]);
  return j.rows[0] ?? null;
}

/** Requeue a copy of a job (typically a dead one), linked back to it. */
export async function replay(job: Job): Promise<Job> {
  const nid = rid('job');
  const r = await db().query<Job>(
    `insert into jobs (id,queue,type,payload,max_attempts,replay_of) values ($1,$2,$3,$4,$5,$6) returning *`,
    [nid, job.queue, job.type, JSON.stringify(job.payload), job.max_attempts, job.id]);
  await db().query(`insert into job_events (job_id,kind,detail) values ($1,'created',$2)`, [nid, 'replayed from ' + job.id]);
  return r.rows[0];
}

/** Simulate a worker dying mid-run: its lease lapses now. */
export async function crash(id: string): Promise<void> {
  await db().query(`update jobs set lease_expires_at = now() - interval '1 second' where id=$1 and status='running'`, [id]);
  await db().query(`insert into job_events (job_id,kind,detail) values ($1,'lease_expired','worker killed mid-run; the lease will expire and another worker will pick it up')`, [id]);
}
