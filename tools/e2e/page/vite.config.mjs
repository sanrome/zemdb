// The page of the tabs (`page.ts`), built with the Vite of the reference app, whose code it runs,
// over the package as `npm run build` left it. Caddy serves it under a path, so its URLs are
// relative.
import { fileURLToPath } from 'node:url';

export default {
  base: './',
  resolve: { alias: { zemdb: fileURLToPath(new URL('../../../packages/zemdb/dist/index.js', import.meta.url)) } },
};
