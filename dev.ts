/* Local dev server: serves public/ and mounts the API handler.
   Needs DATABASE_URL in the environment. Run: npm run dev */
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import handler from './src/handler';

const PORT = Number(process.env.PORT) || 3000;
const ROOT = path.join(__dirname, 'public');
const TYPES: Record<string, string> = { '.html': 'text/html; charset=utf-8', '.css': 'text/css; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.svg': 'image/svg+xml', '.webp': 'image/webp', '.png': 'image/png', '.woff2': 'font/woff2' };

http.createServer((req, res) => {
  const url = req.url || '/';
  if (url.startsWith('/api/')) return void handler(req, res);
  const file = path.join(ROOT, url === '/' ? 'index.html' : url.split('?')[0]);
  if (!file.startsWith(ROOT)) { res.writeHead(403); return void res.end('forbidden'); }
  fs.readFile(file, (err, buf) => {
    if (err) { res.writeHead(404); res.end('not found'); return; }
    res.writeHead(200, { 'content-type': TYPES[path.extname(file)] || 'application/octet-stream' });
    res.end(buf);
  });
}).listen(PORT, () => console.log('dev server on http://localhost:' + PORT));
