import { sslFor } from '../src/db';
import { backoff, clampInt, runHandler } from '../src/queue';

describe('backoff', () => {
  it('doubles from 2 seconds and caps at 60', () => {
    expect([1, 2, 3, 4, 5, 6, 7, 20].map(backoff)).toEqual([2, 4, 8, 16, 32, 60, 60, 60]);
  });
});

describe('clampInt', () => {
  it.each([
    [undefined, 5], ['x', 5], ['3', 3], [0, 1], [99, 25],
  ])('%p → %p', (v, out) => {
    expect(clampInt(v, 1, 25, 5)).toBe(out);
  });
});

describe('sslFor', () => {
  it('uses TLS remotely and skips it locally', () => {
    expect(sslFor('postgres://u:p@host.neon.tech/db')).toEqual({ rejectUnauthorized: false });
    expect(sslFor('postgres://u:p@localhost:5432/db')).toBe(false);
  });
});

describe('runHandler', () => {
  it('fails email.send for its first fail_times attempts, then delivers', async () => {
    const job = { type: 'email.send', payload: { to: 'a@b.c', fail_times: 2 } };
    await expect(runHandler({ ...job, attempts: 1 })).rejects.toThrow('SMTP');
    await expect(runHandler({ ...job, attempts: 2 })).rejects.toThrow('SMTP');
    await expect(runHandler({ ...job, attempts: 3 })).resolves.toMatchObject({ delivered: true });
  });
  it('always fails report.generate and unknown types', async () => {
    await expect(runHandler({ type: 'report.generate', payload: {}, attempts: 9 })).rejects.toThrow('503');
    await expect(runHandler({ type: 'nope', payload: {}, attempts: 1 })).rejects.toThrow('unknown job type');
  });
});
