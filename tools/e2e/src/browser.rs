//! A browser whose tabs are clients of a scenario: `page/browser.mjs`, which drives it with
//! Playwright, and what goes between it and `src/bin/tab.rs`, the process of each tab.

use crate::deployment::HERE;
use crate::process::{command, Process};
use crate::{Order, Reply, Result, Setup};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// The variables with which Playwright finds its browsers, besides those that every process keeps.
const KEPT: [&str; 2] = ["HOME", "PLAYWRIGHT_BROWSERS_PATH"];

/// What a tab tells its browser, a JSON in each line: first the setup.
#[derive(Debug, Serialize)]
pub enum ToTab {
    Setup(Box<Setup>),
    Order(Order),
    /// That of the first `FromTab::Token` that has none yet.
    Token(String),
    /// The page shuts its client down, and then the browser closes the connection.
    Stop,
}

#[derive(Debug, Deserialize)]
pub enum FromTab {
    Reply(Reply),
    /// The page asks for the token of the client of this id.
    Token(String),
    /// What is not of the client: an error of the page, or one that crashed.
    Failed(String),
}

/// A browser, with a storage of its own, which its tabs share.
#[derive(Debug)]
pub struct Browser {
    process: Process,
    socket: PathBuf,
}

impl Browser {
    /// `browser`, with its files in `dir`, called `name`.
    pub(crate) async fn start(browser: &str, dir: &Path, name: &str) -> Result<Self> {
        let page = Path::new(HERE).join("page");
        if !page.join("dist/index.html").exists() {
            return Err("The page of the tabs is not built (README.md)".into());
        }
        let mut command = command("node");
        let kept = KEPT.map(|name| Some((name, std::env::var_os(name)?)));
        command.envs(kept.into_iter().flatten());
        let socket = dir.join(name);
        command.arg(page.join("browser.mjs")).arg(browser);
        // Its path in full may not fit in the address of a socket, also in that of a tab.
        command.arg(name).current_dir(dir);
        let log = dir.join(format!("{name}.log"));
        let mut process = Process::start(browser, command, log)?;
        // Its own line: the socket is there before it listens.
        let log = process.log_path();
        let listens = || {
            let log = std::fs::read_to_string(&log);
            let listens = log.is_ok_and(|log| log.contains("ready for tabs"));
            async move { listens }
        };
        process.until("it listens", listens).await?;
        Ok(Self { process, socket })
    }

    pub(crate) fn socket(&self) -> PathBuf {
        self.socket.clone()
    }

    /// Ends it, once its tabs ended.
    pub async fn stop(mut self) -> Result<()> {
        self.process.stop().await
    }
}
