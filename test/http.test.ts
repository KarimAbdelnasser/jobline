import http from 'node:http';
import type { AddressInfo } from 'node:net';
import handler from '../src/handler';
import { closeDb, ensure } from '../src/db';
import { describeDb, emptyQueue } from './helpers';

describeDb('HTTP API', () => {
  let server: http.Server;
  let base = '';

  beforeAll(async () => {
    await ensure();
    server = http.createServer((req, res) => void handler(req, res));
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    base = 'http://127.0.0.1:' + (server.address() as AddressInfo).port;
  });
  beforeEach(() => emptyQueue());
  afterAll(async () => {
    await new Promise((r) => server.close(r));
    await closeDb();
  });

  const call = async (method: string, path: string, body?: unknown) => {
    const res = await fetch(base + path, { method, headers: { 'content-type': 'application/json' }, body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await res.text();
    return { status: res.status, body: text ? JSON.parse(text) : null };
  };

  it('enqueues, deduplicates and runs a job', async () => {
    const a = await call('POST', '/api/jobs', { type: 'noop', idempotency_key: 'k' });
    expect(a.status).toBe(201);
    const b = await call('POST', '/api/jobs', { type: 'noop', idempotency_key: 'k' });
    expect(b.status).toBe(200);
    expect(b.body.deduplicated).toBe(true);

    const t = await call('POST', '/api/worker/tick', { limit: 5 });
    expect(t.body).toMatchObject({ processed: 1, results: [{ id: a.body.job.id, status: 'succeeded' }] });

    const detail = await call('GET', `/api/jobs/${a.body.job.id}`);
    expect(detail.body.attempts).toHaveLength(1);
  });

  it('validates input and unknown ids', async () => {
    expect((await call('POST', '/api/jobs', {})).status).toBe(400);
    expect((await call('GET', '/api/jobs/job_missing')).status).toBe(404);
    expect((await call('GET', '/api/nope')).status).toBe(404);
  });

  it('reports stats', async () => {
    await call('POST', '/api/jobs', { type: 'noop' });
    const s = await call('GET', '/api/stats');
    expect(s.body.counts).toEqual({ queued: 1 });
  });
});
