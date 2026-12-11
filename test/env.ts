/*
 * Database tests run only against TEST_DATABASE_URL, never DATABASE_URL, so
 * pointing a shell at production can't wipe it. Without it they are skipped.
 */
if (process.env.TEST_DATABASE_URL) process.env.DATABASE_URL = process.env.TEST_DATABASE_URL;
else delete process.env.DATABASE_URL;
delete process.env.POSTGRES_URL;
delete process.env.DATABASE_URL_UNPOOLED;
