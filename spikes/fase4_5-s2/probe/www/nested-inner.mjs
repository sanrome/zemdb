onmessage = async (e) => {
  let opfs = 'no navigator.storage';
  try {
    const root = await navigator.storage.getDirectory();
    const file = await root.getFileHandle('nested-probe-' + Math.random().toString(36).slice(2, 8), { create: true });
    const handle = await file.createSyncAccessHandle();
    handle.write(new Uint8Array([1, 2, 3]), { at: 0 });
    handle.flush();
    opfs = 'sync handle ok, size ' + handle.getSize();
    handle.close();
  } catch (err) {
    opfs = 'error ' + (err && err.name) + ': ' + (err && err.message);
  }
  let locks = typeof navigator.locks;
  postMessage({ got: e.data, name: self.name, opfs, locks });
};
