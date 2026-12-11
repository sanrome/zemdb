// With a sync access handle open on a file of the OPFS: what a move and a removal do, by another
// handle of the same file (as the layer does), by the same handle, and a second sync access handle.
const report = (o) => postMessage(o);
(async () => {
  const root = await navigator.storage.getDirectory();
  const dir = await root.getDirectoryHandle(`mv-${Math.random().toString(36).slice(2, 8)}`, { create: true });
  const put = async (name, text) => {
    const file = await dir.getFileHandle(name, { create: true });
    const handle = await file.createSyncAccessHandle();
    handle.truncate(0);
    handle.write(new TextEncoder().encode(text), { at: 0 });
    handle.flush();
    handle.close();
    return file;
  };
  const listing = async () => {
    const out = [];
    for await (const [name, entry] of dir.entries()) {
      out.push(entry.kind === 'file' ? `${name}=${await (await entry.getFile()).text()}` : `${name}/`);
    }
    return out.sort().join(',');
  };
  const held = (handle) => {
    const bytes = new Uint8Array(16);
    const n = handle.read(bytes, { at: 0 });
    return new TextDecoder().decode(bytes.subarray(0, n));
  };
  const attempt = async (label, fn, after) => {
    let res;
    try {
      await fn();
      res = { kind: 'mv', label, ok: true };
    } catch (error) {
      res = { kind: 'mv', label, ok: false, err: `${error.name}: ${error.message}` };
    }
    res.entries = await listing();
    if (after) {
      try {
        res.after = after();
      } catch (error) {
        res.after = `${error.name}: ${error.message}`;
      }
    }
    report(res);
  };
  // 1. Moved by another handle of the file (what the layer does), with s open.
  const s = await put('s', 's');
  const sh = await s.createSyncAccessHandle();
  await attempt('move s to t, by another handle, s open', async () => (await dir.getFileHandle('s')).move(dir, 't'),
    () => `the open handle reads ${JSON.stringify(held(sh))}`);
  sh.close();
  // 2. Moved by the handle that has it open.
  const u = await put('u', 'u');
  const uh = await u.createSyncAccessHandle();
  await attempt('move u to v, by the same handle, u open', () => u.move(dir, 'v'), () => `the open handle reads ${JSON.stringify(held(uh))}`);
  uh.close();
  // 3. Removed, with w open.
  const w = await put('w', 'w');
  const wh = await w.createSyncAccessHandle();
  await attempt('removeEntry w, w open', () => dir.removeEntry('w'), () => `the open handle reads ${JSON.stringify(held(wh))}`);
  wh.close();
  // 4. A second sync access handle, by another handle of the file.
  const x = await put('x', 'x');
  const xh = await x.createSyncAccessHandle();
  await attempt('createSyncAccessHandle of x by another handle, x open', async () => {
    const second = await (await dir.getFileHandle('x')).createSyncAccessHandle();
    second.close();
  });
  xh.close();
  // 5. Moved onto a destination that is open, by another handle of the source.
  await put('y', 'y');
  const z = await put('z', 'z');
  const zh = await z.createSyncAccessHandle();
  await attempt('move y to z, by another handle, z open', async () => (await dir.getFileHandle('y')).move(dir, 'z'),
    () => `the open handle of z reads ${JSON.stringify(held(zh))}`);
  zh.close();
  report({ kind: 'mvdone', ua: navigator.userAgent });
})().catch((error) => report({ kind: 'mv', label: 'the worker', ok: false, err: `${error.name}: ${error.message}` }));
