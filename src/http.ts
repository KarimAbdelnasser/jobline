import type { IncomingMessage, ServerResponse } from 'node:http';

export type Json = Record<string, unknown>;

export function send(res: ServerResponse, status: number, body: unknown): void {
  res.statusCode = status;
  res.setHeader('content-type', 'application/json; charset=utf-8');
  res.setHeader('access-control-allow-origin', '*');
  res.setHeader('access-control-allow-headers', 'content-type');
  res.setHeader('access-control-allow-methods', 'GET,POST,DELETE,OPTIONS');
  res.end(JSON.stringify(body, null, 2));
}

/** Parse a JSON body; anything unreadable becomes an empty object. */
export function readBody(req: IncomingMessage): Promise<Json> {
  return new Promise((resolve) => {
    let d = '';
    req.on('data', (c: Buffer) => { d += c; if (d.length > 1e6) req.destroy(); });
    req.on('end', () => {
      try {
        const v: unknown = d ? JSON.parse(d) : {};
        resolve(v && typeof v === 'object' && !Array.isArray(v) ? (v as Json) : {});
      } catch { resolve({}); }
    });
  });
}
