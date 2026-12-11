import { db } from '../src/db';

export const hasDb = Boolean(process.env.TEST_DATABASE_URL);
export const describeDb = hasDb ? describe : describe.skip;

/** Start each test from an empty queue. */
export const emptyQueue = () => db().query('truncate job_attempts, job_events, jobs');

/** Make a waiting job due now, standing in for the backoff delay passing. */
export const makeDue = (id: string) => db().query('update jobs set next_attempt_at = now() where id=$1', [id]);

export async function attemptsOf(id: string): Promise<{ attempt: number; outcome: string }[]> {
  const r = await db().query<{ attempt: number; outcome: string }>('select attempt, outcome from job_attempts where job_id=$1 order by id', [id]);
  return r.rows;
}
