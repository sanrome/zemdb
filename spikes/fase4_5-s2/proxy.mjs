// Paso S2 of Fase 4.5 (never merged): the test server of the harness (tools/browser, as it is),
// and a proxy in front of it that injects probe.js into its pages and collects what the pages
// report. Everything else passes through the proxy as it is, streamed both ways: a request whose
// connection the browser closes is cut upstream at once, and one that the server cuts is cut to
// the browser, so that the vias of the test server see what they would see without it.
import { spawn } from 'node:child_process';
import { readFileSync } from 'node:fs';
import http from 'node:http';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';

const PROBE = readFileSync(fileURLToPath(new URL('probe.js', import.meta.url)));
const HOP = new Set(['connection', 'keep-alive', 'proxy-connection', 'te', 'trailer', 'transfer-encoding', 'upgrade']);
const T0 = Date.now();

export const since = () => ((Date.now() - T0) / 1000).toFixed(1);
// Milliseconds since the start, the clock of `rt` in the events.
export const now = () => Date.now() - T0;
export const say = (...args) => console.log(`[${since()}]`, ...args);

// The events that the pages report, in the order they came, each with `rt` (ms since start).
export class Events {
  constructor() {
    this.list = [];
    this.waiters = new Set();
    this.listeners = [];
    this.commands = new Map();
  }

  add(event) {
    event.rt = Date.now() - T0;
    this.list.push(event);
    for (const listener of this.listeners) {
      listener(event);
    }
    for (const waiter of [...this.waiters]) {
      if (waiter.pred(event)) {
        this.waiters.delete(waiter);
        clearTimeout(waiter.timer);
        waiter.resolve(event);
      }
    }
  }

  mark() {
    return this.list.length;
  }

  // The first event from `from` on that satisfies `pred`, or null after `ms`.
  wait(pred, ms, from = 0) {
    const found = this.list.slice(from).find(pred);
    if (found !== undefined) {
      return Promise.resolve(found);
    }
    return new Promise((resolve) => {
      const waiter = { pred, resolve };
      waiter.timer = setTimeout(() => {
        this.waiters.delete(waiter);
        resolve(null);
      }, ms);
      this.waiters.add(waiter);
    });
  }

  find(pred, from = 0) {
    return this.list.slice(from).filter(pred);
  }
}

// Starts the test server on `port`: resolves once it prints its URL. Closing its standard input
// stops it.
export function startServer(binary, www, port) {
  return new Promise((resolve, reject) => {
    const child = spawn(binary, ['--www', www, '--port', String(port)], { stdio: ['pipe', 'pipe', 'pipe'] });
    const exit = new Promise((resolveExit) => child.on('exit', (code, signal) => resolveExit({ code, signal })));
    child.on('error', (error) => reject(error));
    const timer = setTimeout(() => reject(new Error('the test server did not listen within 30 s')), 30_000);
    createInterface({ input: child.stderr }).on('line', (line) => console.log(`[server stderr] ${line}`));
    createInterface({ input: child.stdout }).on('line', (line) => {
      const listening = /^listening on (http:\/\/\S+)$/.exec(line);
      if (listening === null) {
        console.log(`[server] ${line}`);
        return;
      }
      clearTimeout(timer);
      resolve({
        url: listening[1],
        pid: child.pid,
        async stop() {
          child.stdin.end();
          const stopped = await Promise.race([exit, new Promise((r) => setTimeout(() => r(null), 15_000))]);
          if (stopped === null) {
            child.kill('SIGKILL');
            return 'killed after 15 s';
          }
          return `exited ${stopped.signal ?? stopped.code}`;
        },
      });
    });
  });
}

// The proxy on `port`, in front of the test server on `upstream`. `extra` serves other paths of
// /__s2/ (path -> [content type, body]).
export function startProxy({ port, upstream, events, extra = {} }) {
  const server = http.createServer({ noDelay: true, keepAliveTimeout: 5000 }, (req, res) => {
    const path = req.url.split('?')[0];
    if (path === '/__s2/ev' && req.method === 'POST') {
      const chunks = [];
      req.on('data', (chunk) => chunks.push(chunk));
      req.on('end', () => {
        res.writeHead(204, { 'cache-control': 'no-store' }).end();
        try {
          events.add(JSON.parse(Buffer.concat(chunks).toString()));
        } catch (error) {
          say(`a report that does not parse: ${error.message}`);
        }
      });
      return;
    }
    if (path === '/__s2/cmd') {
      // What the driver asks the page of a tab to do (`events.commands`), once.
      const tab = new URL(req.url, 'http://x').searchParams.get('tab');
      const cmd = events.commands.get(tab) ?? null;
      events.commands.delete(tab);
      res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' }).end(JSON.stringify({ cmd }));
      return;
    }
    if (path === '/__s2/probe.js') {
      res.writeHead(200, { 'content-type': 'text/javascript', 'cache-control': 'no-cache' }).end(PROBE);
      return;
    }
    if (path in extra) {
      const [type, body] = extra[path];
      res.writeHead(200, { 'content-type': type, 'cache-control': 'no-cache' }).end(body);
      return;
    }
    forward(req, res, upstream);
  });
  server.on('clientError', (error, socket) => socket.destroy());
  return new Promise((resolve) => server.listen(port, '127.0.0.1', () => resolve(server)));
}

function forward(req, res, upstream) {
  const headers = {};
  for (const [name, value] of Object.entries(req.headers)) {
    if (!HOP.has(name)) {
      headers[name] = value;
    }
  }
  let response = null;
  const up = http.request({
    host: '127.0.0.1', port: upstream, method: req.method, path: req.url, headers, agent: false,
  });
  up.on('socket', (socket) => socket.setNoDelay(true));
  // The browser closed its connection before the response ended: cut it upstream.
  res.on('close', () => {
    if (!res.writableFinished) {
      up.destroy();
      response?.destroy();
    }
  });
  up.on('error', () => {
    // The server closed the connection: without an answer, close the browser's.
    if (!res.headersSent) {
      req.socket.destroy();
    } else {
      res.destroy();
    }
  });
  up.on('response', (upstreamResponse) => {
    response = upstreamResponse;
    const out = {};
    for (const [name, value] of Object.entries(upstreamResponse.headers)) {
      if (!HOP.has(name)) {
        out[name] = value;
      }
    }
    const html = (upstreamResponse.headers['content-type'] ?? '').startsWith('text/html') && req.method === 'GET';
    if (!html) {
      res.writeHead(upstreamResponse.statusCode, upstreamResponse.statusMessage, out);
      res.flushHeaders();
      // Chunk by chunk, with backpressure: a browser that stops reading stops the server.
      upstreamResponse.pipe(res);
      upstreamResponse.on('error', () => res.destroy());
      upstreamResponse.on('close', () => {
        if (!upstreamResponse.complete) {
          res.destroy();
        }
      });
      return;
    }
    const chunks = [];
    upstreamResponse.on('data', (chunk) => chunks.push(chunk));
    upstreamResponse.on('error', () => res.destroy());
    upstreamResponse.on('end', () => {
      const body = inject(Buffer.concat(chunks).toString());
      delete out['content-length'];
      out['content-length'] = Buffer.byteLength(body);
      res.writeHead(upstreamResponse.statusCode, upstreamResponse.statusMessage, out).end(body);
    });
  });
  req.pipe(up);
}

function inject(html) {
  const tag = '<script src="/__s2/probe.js"></script>';
  const charset = /<meta charset="utf-8">/i.exec(html);
  if (charset !== null) {
    const at = charset.index + charset[0].length;
    return `${html.slice(0, at)}\n${tag}${html.slice(at)}`;
  }
  return `${tag}\n${html}`;
}
