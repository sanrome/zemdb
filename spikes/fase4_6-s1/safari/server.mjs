// Spike: serves this directory and appends each POST /log body (one JSON per line) to log.jsonl.
import { createServer } from 'node:http';
import { readFile, appendFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const types = { '.html': 'text/html', '.js': 'text/javascript' };
createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x');
  if (req.method === 'POST' && url.pathname === '/log') {
    let body = '';
    req.on('data', (d) => { body += d; });
    req.on('end', async () => {
      await appendFile(path.join(here, 'log.jsonl'), `${JSON.stringify({ at: Date.now(), ...JSON.parse(body) })}\n`);
      res.end('ok');
    });
    return;
  }
  try {
    const file = path.join(here, path.normalize(url.pathname).replace(/^\/+/, ''));
    const body = await readFile(file);
    res.writeHead(200, { 'content-type': types[path.extname(file)] ?? 'application/octet-stream', 'cache-control': 'no-store' });
    res.end(body);
  } catch {
    res.writeHead(404); res.end();
  }
}).listen(8090, '127.0.0.1');
