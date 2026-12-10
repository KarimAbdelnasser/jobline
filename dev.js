/* Local dev server: serves public/ and mounts api/index.js as a Node handler.
   Needs DATABASE_URL in the environment. Run: node dev.js */
const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const handler = require('./api/index.js');

const PORT = process.env.PORT || 3000;
const TYPES = { '.html': 'text/html; charset=utf-8', '.css': 'text/css; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.svg': 'image/svg+xml', '.webp': 'image/webp', '.png': 'image/png', '.woff2': 'font/woff2' };

http.createServer(async (req, res) => {
  if (req.url.startsWith('/api/')) return handler(req, res);
  const file = path.join(__dirname, 'public', req.url === '/' ? 'index.html' : req.url.split('?')[0]);
  if (!file.startsWith(path.join(__dirname, 'public'))) { res.writeHead(403); return res.end('forbidden'); }
  fs.readFile(file, (err, buf) => {
    if (err) { res.writeHead(404); return res.end('not found'); }
    res.writeHead(200, { 'content-type': TYPES[path.extname(file)] || 'application/octet-stream' });
    res.end(buf);
  });
}).listen(PORT, () => console.log('dev server on http://localhost:' + PORT));
