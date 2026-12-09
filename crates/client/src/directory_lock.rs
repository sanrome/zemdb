//! The lock of the directory of a [`FileMetadata`](crate::FileMetadata), which it takes before it
//! touches any file of the directory. In WebAssembly it is an exclusive Web Lock of the global
//! scope (`navigator.locks`, of the Worker or of the page), named after the directory, which the
//! store holds while it is open: the browser releases it once the store closes, once it is
//! dropped, and once its Worker ends. Natively it is nothing: the lock of `client.lock`, which the
//! system releases with the process, is the lock of the directory. In WebAssembly, its request of a
//! Web Lock by its name and its mode is that of the locks of the tabs too (`request`).

/// The lock of a directory, natively: nothing.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug)]
pub(crate) struct DirectoryLock;

#[cfg(not(target_arch = "wasm32"))]
impl DirectoryLock {
    /// Releases the lock: natively, nothing.
    pub(crate) async fn release(self) {}
}

/// The lock of `dir`, natively: nothing, at once, taken at no instant (nothing is waited for),
/// and nothing told.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) async fn lock(
    _dir: &std::path::Path,
    _wait: bool,
    _cut: Option<crate::dispatch::Cut>,
    _on_locked: Option<crate::dispatch::Granted>,
) -> std::io::Result<(DirectoryLock, Option<crate::rt::Instant>)> {
    Ok((DirectoryLock, None))
}

#[cfg(target_arch = "wasm32")]
pub(crate) use browser::{lock, name, request, DirectoryLock};

#[cfg(target_arch = "wasm32")]
mod browser {
    use js_sys::{Object, Promise, Reflect};
    use std::cell::RefCell;
    use std::io;
    use std::path::Path;
    use std::pin::pin;
    use std::rc::Rc;
    use tokio::sync::oneshot;
    use wasm_bindgen::prelude::*;
    use wasm_bindgen::JsCast;
    use wasm_bindgen_futures::JsFuture;
    use web_sys::AbortController;
    use zemdb_storage::files::OpfsFiles;

    use crate::dispatch::{Cut, Granted};
    use crate::fetch_transport::describe;
    use crate::rt;
    use crate::StoreTaken;
    use futures::future::{self, Either};

    #[wasm_bindgen]
    extern "C" {
        /// The `LockManager` of the Web Locks (`navigator.locks`), which `web-sys` has only with
        /// its unstable APIs.
        type LockManager;

        /// `request(name, options, callback)`: `callback` gets the lock, or `null` if another
        /// holds it and `options` say `ifAvailable`, and holds it until the promise it returns
        /// settles. The promise of the request settles once that one does, and rejects if the
        /// request is aborted while it waits in the queue of the lock.
        #[wasm_bindgen(method, catch)]
        fn request(
            this: &LockManager,
            name: &str,
            options: &Object,
            callback: &js_sys::Function,
        ) -> Result<Promise, JsValue>;
    }

    /// The name of the lock of the directory `dir` of the Origin Private File System: `zemdb:`,
    /// and the names of the directories of `dir` from its root, as the file layer over it resolves
    /// them, joined by `/`. So every way of writing a directory gives its lock one name, and two
    /// directories two names; a path that the layer refuses is refused here, before anything is
    /// touched. The name must not change between versions of the client, or two of them would
    /// open a directory at once. The channel of the tabs of the directory has this name too.
    pub(crate) fn name(dir: &Path) -> io::Result<String> {
        Ok(format!(
            "zemdb:{}",
            OpfsFiles::directory_names(dir)?.join("/")
        ))
    }

    /// A request of a Web Lock, that of a directory or that of a tab ([`request`]): once dropped,
    /// it is taken out of the queue of the lock if it still waits there, and the lock is released
    /// if it was granted, now or once it is.
    #[derive(Debug)]
    pub(crate) struct DirectoryLock {
        /// Resolves the promise that the callback of the lock gives the browser, which releases
        /// the lock once it resolves.
        release: js_sys::Function,
        /// Takes the request out of the queue of the lock while it waits there: `None` for a
        /// request that does not wait. Aborting a request that got the lock does nothing: "Once
        /// the lock has been granted, the signal is ignored", as the specification of the Web
        /// Locks says of the option `signal`.
        abort: Option<AbortController>,
        /// Comes once the request settled: once the browser released the lock it got, or took
        /// the request out of the queue.
        settled: Option<oneshot::Receiver<()>>,
    }

    impl DirectoryLock {
        /// Releases the lock, as dropping it does, and waits until the browser released it: a
        /// request that comes afterwards does not find it taken.
        pub(crate) async fn release(mut self) {
            let settled = self.settled.take();
            drop(self);
            if let Some(settled) = settled {
                drop(settled.await);
            }
        }
    }

    impl Drop for DirectoryLock {
        fn drop(&mut self) {
            if let Some(abort) = &self.abort {
                abort.abort();
            }
            // Resolving a promise does not throw.
            drop(self.release.call0(&JsValue::UNDEFINED));
        }
    }

    /// The error of a call to JavaScript that `what` makes.
    fn failed(what: &str) -> impl FnOnce(JsValue) -> io::Error + '_ {
        move |err| io::Error::other(format!("{what}: {}", describe(&err)))
    }

    /// Asks for the Web Lock `name`, in shared mode if `shared` and exclusive if not: the request,
    /// and what tells whether the lock came, `false` at once if another holds it and the request
    /// does not `wait` (`ifAvailable`), or how the request failed. One that waits, in the order of
    /// the queue of the lock, leaves the queue once it is dropped (with its `AbortSignal`).
    ///
    /// The browser may call the callback of the request until the request settles, also once
    /// what tells is dropped: a task keeps the callback until then, and the request settles once
    /// the lock it got is released, or once it is taken out of the queue, which dropping the
    /// request does. A lock granted to a request that was dropped is released at once.
    pub(crate) fn request(
        name: &str,
        shared: bool,
        wait: bool,
    ) -> io::Result<(DirectoryLock, oneshot::Receiver<io::Result<bool>>)> {
        let mut release = None;
        let held = Promise::new(&mut |resolve, _| release = Some(resolve));
        let abort = match wait {
            true => Some(AbortController::new().map_err(failed("AbortController"))?),
            false => None,
        };
        let release = release.ok_or_else(|| io::Error::other("Promise gave no resolver"))?;
        let (ended, settled) = oneshot::channel();
        let settled = Some(settled);
        let lock = DirectoryLock {
            release,
            abort,
            settled,
        };
        let (granted, answer) = oneshot::channel();
        let granted = Rc::new(RefCell::new(Some(granted)));
        let answered = Rc::clone(&granted);
        let callback = Closure::<dyn FnMut(JsValue) -> Promise>::new(move |got: JsValue| {
            if let Some(granted) = answered.borrow_mut().take() {
                drop(granted.send(Ok(!got.is_null())));
            }
            held.clone()
        });
        let options = Object::new();
        let set = |key: &str, value: &JsValue| Reflect::set(&options, &key.into(), value);
        // The browser takes only one of the two: a request that does not wait leaves no queue.
        let (key, value) = match &lock.abort {
            Some(abort) => ("signal", JsValue::from(abort.signal())),
            None => ("ifAvailable", JsValue::TRUE),
        };
        set(key, &value).map_err(failed(key))?;
        if shared {
            set("mode", &"shared".into()).map_err(failed("mode"))?;
        }
        let navigator = Reflect::get(&js_sys::global(), &"navigator".into());
        let locks = navigator.and_then(|navigator| Reflect::get(&navigator, &"locks".into()));
        let locks: LockManager = locks.map_err(failed("navigator.locks"))?.unchecked_into();
        let callable = callback.as_ref().unchecked_ref();
        let request = locks.request(name, &options, callable);
        let request = request.map_err(failed("navigator.locks.request"))?;
        rt::spawn(async move {
            let settled = JsFuture::from(request).await;
            let granted = granted.borrow_mut().take();
            if let (Err(err), Some(granted)) = (settled, granted) {
                drop(granted.send(Err(failed("navigator.locks.request")(err))));
            }
            drop((callback, ended.send(())));
        });
        Ok((lock, answer))
    }

    /// Takes the lock of `dir`, exclusive, and gives it with the instant it was granted. If
    /// another holds it, the error of a taken store, at once, or, if `wait`, once the other
    /// releases it, in the order of the queue of the lock. Once `cut` ends before the lock came,
    /// the request leaves the queue (or releases the lock it got meanwhile), and once it settled,
    /// the error of a taken store: a lock that came first, also in the poll in which `cut` ends,
    /// is taken, and told to `on_locked`.
    pub(crate) async fn lock(
        dir: &Path,
        wait: bool,
        cut: Option<Cut>,
        on_locked: Option<Granted>,
    ) -> io::Result<(DirectoryLock, Option<rt::Instant>)> {
        let (lock, answer) = request(&name(dir)?, false, wait)?;
        let answer = match cut {
            Some(cut) => match future::select(answer, pin!(cut.ended())).await {
                Either::Left((answer, _)) => answer,
                Either::Right(((), _)) => {
                    lock.release().await;
                    let stopped = format!("{}: the open stopped waiting", dir.display());
                    return Err(StoreTaken::error(stopped));
                }
            },
            None => answer.await,
        };
        match answer {
            Ok(Ok(true)) => {
                if let Some(on_locked) = on_locked {
                    on_locked.tell();
                }
                Ok((lock, Some(rt::now())))
            }
            Ok(Ok(false)) => {
                let message = format!("{} is held by another client", dir.display());
                Err(StoreTaken::error(message))
            }
            Ok(Err(err)) => Err(err),
            Err(_) => Err(io::Error::other("the request of the lock ended unanswered")),
        }
    }
}

#[cfg(all(test, target_arch = "wasm32"))]
#[path = "tests/directory_lock.rs"]
mod tests;
