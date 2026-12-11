import crypto from 'node:crypto';
import { Pool } from 'pg';

export const CONN = process.env.DATABASE_URL || process.env.POSTGRES_URL || process.env.DATABASE_URL_UNPOOLED;

/** Hosted Postgres needs TLS; a local server usually has none. */
export function sslFor(conn: string | undefined): false | { rejectUnauthorized: false } {
  if (!conn) return false;
  if (/sslmode=disable/.test(conn) || /@(localhost|127\.0\.0\.1)(:\d+)?\//.test(conn)) return false;
  return { rejectUnauthorized: false };
}

let pool: Pool | null = null;
export const db = (): Pool =>
  pool || (pool = new Pool({ connectionString: CONN, ssl: sslFor(CONN), max: 3, idleTimeoutMillis: 8000, connectionTimeoutMillis: 8000 }));

export async function closeDb(): Promise<void> {
  const p = pool;
  pool = null;
  ready = null;
  if (p) await p.end();
}

export const rid = (prefix: string): string => prefix + '_' + crypto.randomBytes(8).toString('hex');

let ready: Promise<void> | null = null;
export const ensure = (): Promise<void> =>
  (ready = ready || init().catch((e: unknown) => { ready = null; throw e; }));

export async function init(): Promise<void> {
  const c = db();
  await c.query(`
    create table if not exists jobs (
      id text primary key,
      queue text not null default 'default',
      type text not null,
      payload jsonb not null default '{}'::jsonb,
      idempotency_key text,
      status text not null default 'queued',
      attempts integer not null default 0,
      max_attempts integer not null default 5,
      next_attempt_at timestamptz not null default now(),
      lease_expires_at timestamptz,
      last_error text,
      result jsonb,
      replay_of text,
      created_at timestamptz not null default now(),
      updated_at timestamptz not null default now(),
      finished_at timestamptz
    );
    create unique index if not exists jobs_idem on jobs (queue, idempotency_key) where idempotency_key is not null;
    create index if not exists jobs_due on jobs (status, next_attempt_at);
    create table if not exists job_attempts (
      id bigserial primary key,
      job_id text not null references jobs(id) on delete cascade,
      attempt integer not null,
      started_at timestamptz not null default now(),
      finished_at timestamptz,
      outcome text,
      error text,
      duration_ms integer
    );
    create table if not exists job_events (
      id bigserial primary key,
      job_id text not null references jobs(id) on delete cascade,
      ts timestamptz not null default now(),
      kind text not null,
      detail text
    );
  `);
  const n = await c.query<{ n: number }>('select count(*)::int as n from jobs');
  if (n.rows[0].n === 0) await seed();
}

export async function seed(): Promise<void> {
  const c = db();
  const demo = [
    { type: 'email.send', payload: { to: 'sam@northwind.demo', template: 'welcome', fail_times: 1 }, key: 'seed-1' },
    { type: 'report.generate', payload: { report: 'monthly-revenue', rows: 48210 }, key: 'seed-2' },
    { type: 'webhook.deliver', payload: { url: 'https://hooks.northwind.demo/orders', event: 'order.created' }, key: 'seed-3' },
    { type: 'noop', payload: { note: 'health check' }, key: 'seed-4' },
    { type: 'email.send', payload: { to: 'ops@northwind.demo', template: 'digest', fail_times: 2 }, key: 'seed-5' },
  ];
  for (const d of demo) {
    const id = rid('job');
    await c.query(`insert into jobs (id,type,payload,idempotency_key,status,max_attempts,created_at,next_attempt_at) values ($1,$2,$3,$4,'queued',5, now() - interval '2 minutes', now() - interval '2 minutes')`, [id, d.type, JSON.stringify(d.payload), d.key]);
    await c.query(`insert into job_events (job_id,kind,detail) values ($1,'created','submitted by seed')`, [id]);
  }
  // one already dead, so the dead-letter column is not empty on first load
  const deadId = rid('job');
  await c.query(`insert into jobs (id,type,payload,idempotency_key,status,attempts,max_attempts,last_error,created_at,updated_at,finished_at) values ($1,'report.generate',$2,'seed-6','dead',5,5,'upstream report service returned 503', now() - interval '40 minutes', now() - interval '30 minutes', now() - interval '30 minutes')`, [deadId, JSON.stringify({ report: 'churn-cohort' })]);
  for (let i = 1; i <= 5; i++) {
    await c.query(`insert into job_attempts (job_id,attempt,started_at,finished_at,outcome,error,duration_ms) values ($1,$2, now() - interval '30 minutes', now() - interval '30 minutes', 'failed', 'upstream report service returned 503', 120)`, [deadId, i]);
  }
  await c.query(`insert into job_events (job_id,kind,detail) values ($1,'created','submitted by seed'),($1,'dead','moved to dead letter after 5 attempts')`, [deadId]);
  // a succeeded one for the history
  const doneId = rid('job');
  await c.query(`insert into jobs (id,type,payload,idempotency_key,status,attempts,max_attempts,created_at,updated_at,finished_at,result) values ($1,'webhook.deliver',$2,'seed-7','succeeded',1,5, now() - interval '15 minutes', now() - interval '15 minutes', now() - interval '15 minutes', $3)`, [doneId, JSON.stringify({ url: 'https://hooks.northwind.demo/ping' }), JSON.stringify({ delivered: true, status: 200 })]);
  await c.query(`insert into job_attempts (job_id,attempt,started_at,finished_at,outcome,duration_ms) values ($1,1, now() - interval '15 minutes', now() - interval '15 minutes', 'succeeded', 88)`, [doneId]);
}
