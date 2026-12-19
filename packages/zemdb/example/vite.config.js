import { defineConfig } from 'vite';

// The build is served under a path of its own (`/example/` of the tests of the package), so its
// URLs are relative. In development (`vite dev`), the package installed by its path (a symlink) is
// outside the root, so `server.fs.allow` takes its directory, or Vite refuses its wasm (DC52).
export default defineConfig({
  base: './',
  server: { fs: { allow: ['.', '..'] } },
});
