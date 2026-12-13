import { appendFileSync } from 'node:fs';
import { defineConfig, searchForWorkspaceRoot } from 'vite';

// Appends what the page posts to /__spike_result to the file SPIKE_OUT (for Safari, opened by hand).
const collect = (server) => { server.middlewares.use('/__spike_result', (req, res) => {
  let body = '';
  req.on('data', (d) => { body += d; });
  req.on('end', () => {
    if (process.env.SPIKE_OUT) appendFileSync(process.env.SPIKE_OUT, `${body}\n`);
    res.end('ok');
  });
}); };

// SPIKE_EXCLUDE=1: `optimizeDeps.exclude: ['zemdb']`. SPIKE_ALLOW=1: `server.fs.allow` with the
// package's real directory. SPIKE_WORKER_ES=1: `worker.format: 'es'`.
const env = process.env;
export default defineConfig({
  plugins: [{ name: 'collect', configureServer: collect, configurePreviewServer: collect }],
  optimizeDeps: env.SPIKE_EXCLUDE === '1' ? { exclude: ['zemdb'] } : {},
  server: {
    port: 5173, strictPort: true,
    ...(env.SPIKE_ALLOW === '1' ? { fs: { allow: [searchForWorkspaceRoot(process.cwd()), '../pkg'] } } : {}),
  },
  preview: { port: 4173, strictPort: true },
  worker: env.SPIKE_WORKER_ES === '1' ? { format: 'es' } : {},
  logLevel: 'warn',
});
