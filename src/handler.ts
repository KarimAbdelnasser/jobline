import type { IncomingMessage, ServerResponse } from 'node:http';
import { CONN, db, ensure, seed } from './db';
import { send, readBody } from './http';
import { clampInt, crash, enqueue, getJob, replay, tick } from './queue';

async function handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
  const url = new URL(req.url || '/', 'http://local');
  const p = url.pathname.replace(/\/+$/, '') || '/';
  const method = req.method || 'GET';
  if (method === 'OPTIONS') return send(res, 204, {});

  if (p === '/api/jobs' && method === 'POST') {
    const b = await readBody(req);
    if (!b.type) return send(res, 400, { error: 'invalid_request', message: 'type is required' });
    const { job, deduplicated } = await enqueue(b as { type: string });
    return deduplicated
      ? send(res, 200, { job, deduplicated, message: 'A job with this idempotency key already exists; the original was returned and no second job was created.' })
      : send(res, 201, { job, deduplicated });
  }

  if (p === '/api/jobs' && method === 'GET') {
    const status = url.searchParams.get('status');
    const limit = clampInt(url.searchParams.get('limit'), 1, 100, 40);
    const r = status && status !== 'all'
      ? await db().query('select * from jobs where status=$1 order by updated_at desc limit $2', [status, limit])
      : await db().query('select * from jobs order by updated_at desc limit $1', [limit]);
    return send(res, 200, { jobs: r.rows });
  }

  const m = p.match(/^\/api\/jobs\/([^/]+)(\/[a-z]+)?$/);
  if (m) {
    const id = m[1]; const action = m[2] || '';
    const job = await getJob(id);
    if (!job) return send(res, 404, { error: 'not_found', message: 'No job ' + id });
    if (!action) {
      const [a, e] = await Promise.all([
        db().query('select * from job_attempts where job_id=$1 order by id asc', [id]),
        db().query('select * from job_events where job_id=$1 order by id asc', [id]),
      ]);
      return send(res, 200, { job, attempts: a.rows, events: e.rows });
    }
    if (action === '/replay' && method === 'POST') {
      return send(res, 201, { job: await replay(job), replayed_from: id });
    }
    if (action === '/crash' && method === 'POST') {
      await crash(id);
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
    const counts = await c.query<{ status: string; n: number }>(`select status, count(*)::int as n from jobs group by status`);
    const thr = await c.query(`select date_trunc('minute', finished_at) as bucket, count(*)::int as n from job_attempts where finished_at > now() - interval '30 minutes' group by 1 order by 1`);
    const att = await c.query<{ avg_attempts: string; dead: number; done: number }>(`select coalesce(round(avg(attempts),2),0) as avg_attempts, count(*) filter (where status='dead')::int as dead, count(*) filter (where status='succeeded')::int as done from jobs`);
    return send(res, 200, {
      counts: counts.rows.reduce<Record<string, number>>((a, r) => ({ ...a, [r.status]: r.n }), {}),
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

export default async function handler(req: IncomingMessage, res: ServerResponse): Promise<void> {
  try {
    if (!CONN) return send(res, 503, { error: 'database_unavailable', message: 'DATABASE_URL is not configured.' });
    await ensure();
    await handle(req, res);
  } catch (e) {
    console.error('handler error', e);
    send(res, 500, { error: 'internal_error', message: String((e as Error).message || e) });
  }
}
