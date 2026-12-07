'use strict';
const crypto = require('crypto');
const { Pool } = require('pg');

const CONN = process.env.DATABASE_URL || process.env.POSTGRES_URL || process.env.DATABASE_URL_UNPOOLED;
let pool = null;
const db = () => pool || (pool = new Pool({ connectionString: CONN, ssl: { rejectUnauthorized: false }, max: 3, idleTimeoutMillis: 8000, connectionTimeoutMillis: 8000 }));

let ready = null;
const ensure = () => (ready = ready || init().catch((e) => { ready = null; throw e; }));

const BACKOFF = (attempt) => Math.min(60, Math.pow(2, attempt)); // 2,4,8,16,32,60
const rid = (p) => p + '_' + crypto.randomBytes(8).toString('hex');

async function init() {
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
  const n = await c.query('select count(*)::int as n from jobs');
  if (n.rows[0].n === 0) await seed();
}

async function seed() {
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

function send(res, status, body) {
  res.statusCode = status;
  res.setHeader('content-type', 'application/json; charset=utf-8');
  res.setHeader('access-control-allow-origin', '*');
  res.setHeader('access-control-allow-headers', 'content-type');
  res.setHeader('access-control-allow-methods', 'GET,POST,DELETE,OPTIONS');
  res.end(JSON.stringify(body, null, 2));
}
function readBody(req) {
  return new Promise((resolve) => {
    let d = '';
    req.on('data', (c) => { d += c; if (d.length > 1e6) req.destroy(); });
    req.on('end', () => { try { resolve(d ? JSON.parse(d) : {}); } catch { resolve({}); } });
  });
}
const clampInt = (v, min, max, dflt) => { const n = parseInt(v, 10); return Number.isNaN(n) ? dflt : Math.min(max, Math.max(min, n)); };

// ---------- the job handler (simulated work with deterministic failures) ----------
async function runHandler(job) {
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

// ---------- worker ----------
async function tick(limit) {
  const c = db();
  const claimed = await c.query(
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
            lease_expires_at = now() + interval '20 seconds',
            updated_at = now()
       from picked
      where j.id = picked.id
      returning j.*`, [clampInt(limit, 1, 25, 5)]);
  const out = [];
  for (const job of claimed.rows) {
    const started = Date.now();
    let result = null; let error = null;
    try { result = await runHandler(job); } catch (e) { error = String(e.message || e); }
    const ms = Date.now() - started;
    if (!error) {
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
      const delay = BACKOFF(job.attempts);
      await c.query(`update jobs set status='retrying', last_error=$2, next_attempt_at = now() + ($3 || ' seconds')::interval, updated_at=now(), lease_expires_at=null where id=$1`, [job.id, error, String(delay)]);
      await c.query(`insert into job_attempts (job_id,attempt,outcome,error,duration_ms,finished_at) values ($1,$2,'failed',$3,$4,now())`, [job.id, job.attempts, error, ms]);
      await c.query(`insert into job_events (job_id,kind,detail) values ($1,'retry',$2)`, [job.id, 'attempt ' + job.attempts + ' failed, next attempt in ' + delay + 's']);
      out.push({ id: job.id, status: 'retrying', attempt: job.attempts, retry_in: delay });
    }
  }
  return out;
}

async function handle(req, res) {
  const url = new URL(req.url, 'http://local');
  const p = url.pathname.replace(/\/+$/, '') || '/';
  const method = req.method || 'GET';
  if (method === 'OPTIONS') return send(res, 204, {});

  if (p === '/api/jobs' && method === 'POST') {
    const b = await readBody(req);
    if (!b.type) return send(res, 400, { error: 'invalid_request', message: 'type is required' });
    const id = rid('job');
    const max = clampInt(b.max_attempts, 1, 10, 5);
    const key = b.idempotency_key ? String(b.idempotency_key).slice(0, 80) : null;
    try {
      const r = await db().query(
        `insert into jobs (id,type,payload,idempotency_key,max_attempts) values ($1,$2,$3,$4,$5) returning *`,
        [id, String(b.type).slice(0, 40), JSON.stringify(b.payload || {}), key, max]);
      await db().query(`insert into job_events (job_id,kind,detail) values ($1,'created',$2)`, [id, key ? 'submitted with idempotency key ' + key : 'submitted']);
      return send(res, 201, { job: r.rows[0], deduplicated: false });
    } catch (e) {
      if (String(e.code) === '23505') {
        const r = await db().query('select * from jobs where queue=$1 and idempotency_key=$2', [b.queue || 'default', key]);
        return send(res, 200, { job: r.rows[0], deduplicated: true, message: 'A job with this idempotency key already exists; the original was returned and no second job was created.' });
      }
      throw e;
    }
  }

  if (p === '/api/jobs' && method === 'GET') {
    const status = url.searchParams.get('status');
    const limit = clampInt(url.searchParams.get('limit'), 1, 100, 40);
    const r = status && status !== 'all'
      ? await db().query('select * from jobs where status=$1 order by updated_at desc limit $2', [status, limit])
      : await db().query('select * from jobs order by updated_at desc limit $1', [limit]);
    return send(res, 200, { jobs: r.rows });
  }

  let m = p.match(/^\/api\/jobs\/([^/]+)(\/[a-z]+)?$/);
  if (m) {
    const id = m[1]; const action = m[2] || '';
    const j = await db().query('select * from jobs where id=$1', [id]);
    if (j.rowCount === 0) return send(res, 404, { error: 'not_found', message: 'No job ' + id });
    if (!action) {
      const [a, e] = await Promise.all([
        db().query('select * from job_attempts where job_id=$1 order by id asc', [id]),
        db().query('select * from job_events where job_id=$1 order by id asc', [id]),
      ]);
      return send(res, 200, { job: j.rows[0], attempts: a.rows, events: e.rows });
    }
    if (action === '/replay' && method === 'POST') {
      const nid = rid('job');
      const r = await db().query(
        `insert into jobs (id,queue,type,payload,max_attempts,replay_of) values ($1,$2,$3,$4,$5,$6) returning *`,
        [nid, j.rows[0].queue, j.rows[0].type, JSON.stringify(j.rows[0].payload), j.rows[0].max_attempts, id]);
      await db().query(`insert into job_events (job_id,kind,detail) values ($1,'created',$2)`, [nid, 'replayed from ' + id]);
      return send(res, 201, { job: r.rows[0], replayed_from: id });
    }
    if (action === '/crash' && method === 'POST') {
      await db().query(`update jobs set lease_expires_at = now() - interval '1 second' where id=$1 and status='running'`, [id]);
      await db().query(`insert into job_events (job_id,kind,detail) values ($1,'lease_expired','worker killed mid-run; the lease will expire and another worker will pick it up')`, [id]);
      return send(res, 200, { ok: true, message: 'Lease expired. The next tick reclaims this job, which is why delivery is at-least-once.' });
    }
  }

  if (p === '/api/worker/tick' && method === 'POST') {
    const b = await readBody(req);
    const done = await tick(b.limit);
    return send(res, 200, { processed: done.length, results: done });
  }

  if (p === '/api/stats' && method === 'GET') {
    const c = db();
    const counts = await c.query(`select status, count(*)::int as n from jobs group by status`);
    const thr = await c.query(`select date_trunc('minute', finished_at) as bucket, count(*)::int as n from job_attempts where finished_at > now() - interval '30 minutes' group by 1 order by 1`);
    const att = await c.query(`select coalesce(round(avg(attempts),2),0) as avg_attempts, count(*) filter (where status='dead')::int as dead, count(*) filter (where status='succeeded')::int as done from jobs`);
    return send(res, 200, {
      counts: counts.rows.reduce((a, r) => ({ ...a, [r.status]: r.n }), {}),
      throughput: thr.rows,
      avg_attempts: Number(att.rows[0].avg_attempts),
      totals: { dead: att.rows[0].dead, succeeded: att.rows[0].done },
    });
  }

  if (p === '/api/demo/reset' && method === 'POST') {
    await db().query('truncate job_attempts, job_events, jobs');
    await seed();
    return send(res, 200, { ok: true });
  }

  return send(res, 404, { error: 'not_found', message: 'No route for ' + method + ' ' + p });
}

module.exports = async (req, res) => {
  try {
    if (!CONN) return send(res, 503, { error: 'database_unavailable', message: 'DATABASE_URL is not configured.' });
    await ensure();
    await handle(req, res);
  } catch (e) {
    console.error('handler error', e);
    send(res, 500, { error: 'internal_error', message: String(e.message || e) });
  }
};
