//! A process that a test starts, with its log in a file, and that does not outlive the test, unless
//! the process of the tests itself is killed.

use crate::Result;
use std::ffi::OsStr;
use std::fs::File;
use std::future::Future;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::Duration;
use tokio::time::{timeout_at, Instant};

/// The longest a condition may take: it only cuts a test that hangs.
pub(crate) const DEADLINE: Duration = Duration::from_secs(60);

/// How often a condition is looked at.
const TICK: Duration = Duration::from_millis(5);

/// How much of the end of a log an error shows, in characters.
const SHOWN: usize = 4000;

/// What a command keeps of the environment.
const KEPT: [&str; 3] = ["PATH", "TMPDIR", "RUST_BACKTRACE"];

/// A command for `program` with an environment of its own: neither a proxy, which would take the
/// requests to the local sockets elsewhere, nor a setting of the server that the shell exports.
pub(crate) fn command(program: impl AsRef<OsStr>) -> Command {
    let mut command = Command::new(program);
    command.env_clear();
    command.envs(
        KEPT.iter()
            .filter_map(|name| Some((name, std::env::var_os(name)?))),
    );
    command
}

/// Whether the process `pid` exists, also one that ended and that nobody waited for.
pub fn alive(pid: u32) -> bool {
    let mut kill = Command::new("kill");
    kill.args(["-0", &pid.to_string()]).stderr(Stdio::null());
    kill.status().is_ok_and(|status| status.success())
}

/// A process with its output in a log. Dropped, it is killed, and gone once the drop returns.
#[derive(Debug)]
pub struct Process {
    name: String,
    child: Child,
    log: PathBuf,
}

impl Process {
    /// Starts `command`, called `name` in the errors, with its output in a new file at `log`.
    pub(crate) fn start(name: &str, mut command: Command, log: PathBuf) -> Result<Self> {
        let output = File::create(&log)?;
        command
            .stdin(Stdio::null())
            .stdout(output.try_clone()?)
            .stderr(output);
        let child = (command.spawn()).map_err(|err| {
            let program = command.get_program().to_string_lossy().into_owned();
            format!("{name} did not start: {program}: {err}")
        })?;
        let name = name.to_string();
        Ok(Self { name, child, log })
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    pub(crate) fn log_path(&self) -> PathBuf {
        self.log.clone()
    }

    /// What it wrote so far.
    pub fn log(&self) -> Result<String> {
        Ok(String::from_utf8_lossy(&std::fs::read(&self.log)?).into_owned())
    }

    /// Waits until `is`, or fails if the process ends before, or if it takes too long.
    pub(crate) async fn until<F: Future<Output = bool>>(
        &mut self,
        what: &str,
        mut is: impl FnMut() -> F,
    ) -> Result<()> {
        let deadline = Instant::now() + DEADLINE;
        loop {
            if let Some(status) = self.child.try_wait()? {
                return Err(self.failed(&format!("ended ({status}) before {what}")));
            }
            // One that hangs is not one that holds.
            if timeout_at(deadline, is()).await == Ok(true) {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(self.failed(&format!("runs, and not {what} in {DEADLINE:?}")));
            }
            tokio::time::sleep(TICK).await;
        }
    }

    /// Kills it (`SIGKILL`): it runs nothing more. One that ended by itself is an error.
    pub fn kill(&mut self) -> Result<()> {
        self.running()?;
        self.child.kill()?;
        self.child.wait()?;
        self.without_a_panic()
    }

    /// Asks it to stop (`SIGTERM`) and waits until it ends, with success and without a panic in
    /// its log. One that ended by itself is an error.
    pub async fn stop(&mut self) -> Result<()> {
        self.running()?;
        let pid = self.pid().to_string();
        let sent = Command::new("kill").args(["-TERM", &pid]).status()?;
        if !sent.success() {
            return Err(self.failed("did not take the signal"));
        }
        self.ends().await
    }

    /// Waits until it ends by itself, with success and without a panic in its log.
    pub async fn wait(mut self) -> Result<()> {
        self.ends().await
    }

    /// Fails if it ended.
    pub(crate) fn running(&mut self) -> Result<()> {
        match self.child.try_wait()? {
            Some(status) => Err(self.failed(&format!("had ended by itself ({status})"))),
            None => Ok(()),
        }
    }

    async fn ends(&mut self) -> Result<()> {
        let status = self.exit().await?;
        if !status.success() {
            return Err(self.failed(&format!("ended with an error ({status})")));
        }
        self.without_a_panic()
    }

    async fn exit(&mut self) -> Result<ExitStatus> {
        let deadline = Instant::now() + DEADLINE;
        loop {
            if let Some(status) = self.child.try_wait()? {
                return Ok(status);
            }
            if Instant::now() > deadline {
                return Err(self.failed(&format!("did not end in {DEADLINE:?}")));
            }
            tokio::time::sleep(TICK).await;
        }
    }

    fn without_a_panic(&self) -> Result<()> {
        match self.log()?.contains("panicked at") {
            true => Err(self.failed("panicked")),
            false => Ok(()),
        }
    }

    /// The error that it `did`, with the end of its log.
    fn failed(&self, did: &str) -> crate::Error {
        let log = (self.log()).unwrap_or_else(|err| format!("not read: {err}"));
        let skipped = log.chars().count().saturating_sub(SHOWN);
        let end: String = log.chars().skip(skipped).collect();
        let (name, path) = (&self.name, self.log.display());
        format!("{name} {did}. Its log, {path}:\n{end}").into()
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        // Both do nothing in one that ended and was waited for.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[cfg(test)]
#[path = "tests/process.rs"]
mod tests;
