import { closeDb, db, ensure } from '../src/db';
import { crash, enqueue, getJob, replay, tick } from '../src/queue';
import { attemptsOf, describeDb, emptyQueue, makeDue } from './helpers';

describeDb('queue against Postgres', () => {
  beforeAll(() => ensure());
  beforeEach(() => emptyQueue());
  afterAll(() => closeDb());

  describe('claiming', () => {
    it('gives each job to exactly one of several concurrent workers', async () => {
      const ids = new Set<string>();
      for (let i = 0; i < 30; i++) ids.add((await enqueue({ type: 'noop', payload: { i } })).job.id);

      const runs = await Promise.all(Array.from({ length: 6 }, () => tick(5)));
      const claimed = runs.flat().map((r) => r.id);

      expect(claimed).toHaveLength(30);
      expect(new Set(claimed).size).toBe(30);
      const r = await db().query<{ n: number }>("select count(*)::int as n from jobs where status='succeeded' and attempts=1");
      expect(r.rows[0].n).toBe(30);
    });

    it('skips rows another worker is claiming, without waiting for them', async () => {
      const ids: string[] = [];
      for (let i = 0; i < 10; i++) ids.push((await enqueue({ type: 'noop', payload: { i } })).job.id);
      const locked = ids.slice(0, 3);

      // another worker is mid-claim on three of the jobs: it holds their row locks
      const other = await db().connect();
      try {
        await other.query('begin');
        await other.query('select id from jobs where id = any($1) for update', [locked]);

        const t0 = Date.now();
        const got = await Promise.race([
          tick(25),
          new Promise<'blocked'>((r) => setTimeout(() => r('blocked'), 5000)),
        ]);
        expect(got).not.toBe('blocked');
        const claimed = (got as { id: string }[]).map((r) => r.id).sort();
        expect(claimed).toEqual(ids.slice(3).sort());
        expect(Date.now() - t0).toBeLessThan(5000);
      } finally {
        await other.query('rollback');
        other.release();
      }
      // once released, the remaining three are claimable
      expect((await tick(25)).map((r) => r.id).sort()).toEqual([...locked].sort());
    });

    it('claims nothing when nothing is due', async () => {
      const { job } = await enqueue({ type: 'noop' });
      await db().query("update jobs set next_attempt_at = now() + interval '1 hour' where id=$1", [job.id]);
      expect(await tick(5)).toEqual([]);
    });
  });

  describe('retries', () => {
    it('backs off 2 s then 4 s, then succeeds on the third attempt', async () => {
      const { job } = await enqueue({ type: 'email.send', payload: { to: 'sam@x.demo', fail_times: 2 } });

      expect(await tick()).toEqual([{ id: job.id, status: 'retrying', attempt: 1, retry_in: 2 }]);
      const waiting = await getJob(job.id);
      const wait = (new Date(waiting!.next_attempt_at).getTime() - Date.now()) / 1000;
      expect(wait).toBeGreaterThan(1);
      expect(wait).toBeLessThanOrEqual(2);
      expect(await tick()).toEqual([]);

      await makeDue(job.id);
      expect(await tick()).toEqual([{ id: job.id, status: 'retrying', attempt: 2, retry_in: 4 }]);
      await makeDue(job.id);
      expect(await tick()).toEqual([{ id: job.id, status: 'succeeded', attempt: 3 }]);

      expect((await attemptsOf(job.id)).map((a) => a.outcome)).toEqual(['failed', 'failed', 'succeeded']);
      expect((await getJob(job.id))!.last_error).toBeNull();
    });

    it('moves a job to the dead-letter queue after max_attempts, with the reason', async () => {
      const { job } = await enqueue({ type: 'report.generate', max_attempts: 3 });
      for (let i = 0; i < 3; i++) { await makeDue(job.id); await tick(); }

      const dead = await getJob(job.id);
      expect(dead).toMatchObject({ status: 'dead', attempts: 3, last_error: 'upstream report service returned 503' });
      await makeDue(job.id);
      expect(await tick()).toEqual([]);
    });

    it('replays a dead job as a new queued job linked to it', async () => {
      const { job } = await enqueue({ type: 'report.generate', max_attempts: 1 });
      await tick();
      const copy = await replay((await getJob(job.id))!);
      expect(copy).toMatchObject({ status: 'queued', attempts: 0, replay_of: job.id, type: 'report.generate' });
    });
  });

  describe('leases', () => {
    it('reclaims a running job once its worker dies and the lease lapses', async () => {
      const { job } = await enqueue({ type: 'noop' });
      // a worker claimed it and is still inside its lease
      await db().query("update jobs set status='running', attempts=1, lease_expires_at = now() + interval '20 seconds' where id=$1", [job.id]);
      expect(await tick()).toEqual([]);

      await crash(job.id);
      expect(await tick()).toEqual([{ id: job.id, status: 'succeeded', attempt: 2 }]);
    });
  });

  describe('idempotency keys', () => {
    it('returns the first job for a repeated key', async () => {
      const a = await enqueue({ type: 'noop', idempotency_key: 'order-42' });
      const b = await enqueue({ type: 'noop', idempotency_key: 'order-42' });
      expect(a.deduplicated).toBe(false);
      expect(b).toMatchObject({ deduplicated: true, job: { id: a.job.id } });
    });

    it('lets only one of many concurrent submissions with the same key in', async () => {
      const results = await Promise.all(Array.from({ length: 8 }, () => enqueue({ type: 'noop', idempotency_key: 'burst' })));
      expect(new Set(results.map((r) => r.job.id)).size).toBe(1);
      expect(results.filter((r) => !r.deduplicated)).toHaveLength(1);
    });

    it('scopes keys to the queue the job was submitted to', async () => {
      const a = await enqueue({ type: 'noop', queue: 'emails', idempotency_key: 'k1' });
      const again = await enqueue({ type: 'noop', queue: 'emails', idempotency_key: 'k1' });
      const other = await enqueue({ type: 'noop', queue: 'reports', idempotency_key: 'k1' });
      expect(a.job.queue).toBe('emails');
      expect(again).toMatchObject({ deduplicated: true, job: { id: a.job.id } });
      expect(other.deduplicated).toBe(false);
    });
  });
});
