//! A process that a test starts, with its log in a file, and that does not outlive the test, unless
//! the process of the tests itself is killed.

use crate::Result;
use std::ffi::OsStr;
use std::fs::File;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, ExitStatus, Stdio};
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

/// Asks until there is an answer, or fails if there is none after a long time.
pub(crate) async fn eventually<T, F: Future<Output = Result<Option<T>>>>(
    what: &str,
    mut ask: impl FnMut() -> F,
) -> Result<T> {
    let asking = async {
        loop {
            if let Some(answer) = ask().await? {
                return Ok(answer);
            }
            tokio::time::sleep(TICK).await;
        }
    };
    let answered = tokio::time::timeout(DEADLINE, asking).await;
    answered.map_err(|_| format!("Not {what} in {DEADLINE:?}"))?
}

/// The memory of a process, in bytes: the resident one, with what it maps of its binary.
#[derive(Clone, Copy, Debug)]
pub struct Memory {
    pub now: u64,
    /// The most that it had so far.
    pub peak: u64,
    /// The most that it had reserved so far, touched or not: its address space, with the stacks of
    /// its threads.
    pub reserved: u64,
}

impl Memory {
    fn of(pid: u32) -> Result<Self> {
        let status = std::fs::read_to_string(format!("/proc/{pid}/status"))?;
        let field = |name: &str| {
            let line = status.lines().find_map(|line| line.strip_prefix(name));
            // One that ended, and that nobody waited for, does not have them.
            let kib = line.and_then(|line| line.trim().strip_suffix(" kB"));
            let kib: u64 = kib.ok_or_else(|| format!("{pid} has no {name}"))?.parse()?;
            Result::<_>::Ok(kib * 1024)
        };
        Ok(Self {
            now: field("VmRSS:")?,
            peak: field("VmHWM:")?,
            reserved: field("VmPeak:")?,
        })
    }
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
        command.stdin(Stdio::null()).stdout(output.try_clone()?);
        Self::spawn(name, command, log, output)
    }

    /// Starts `command` as [`start`](Self::start), with only its errors in the log, and gives its
    /// input and its output.
    pub(crate) fn start_talking(
        name: &str,
        mut command: Command,
        log: PathBuf,
    ) -> Result<(Self, ChildStdin, ChildStdout)> {
        let errors = File::create(&log)?;
        command.stdin(Stdio::piped()).stdout(Stdio::piped());
        let mut process = Self::spawn(name, command, log, errors)?;
        let (input, output) = (process.child.stdin.take(), process.child.stdout.take());
        let (input, output) = input.zip(output).ok_or("A process without its pipes")?;
        Ok((process, input, output))
    }

    fn spawn(name: &str, mut command: Command, log: PathBuf, errors: File) -> Result<Self> {
        command.stderr(errors);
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

    /// The memory that it has, as the system counts it. An error, if it ended. Linux only.
    pub fn memory(&self) -> Result<Memory> {
        Memory::of(self.pid())
    }

    /// Waits until its memory `is` as `what` says.
    pub async fn until_memory(&mut self, what: &str, is: impl Fn(Memory) -> bool) -> Result<()> {
        let pid = self.pid();
        let holds = || {
            let holds = Memory::of(pid).is_ok_and(&is);
            async move { holds }
        };
        let waited = self.until(what, holds).await;
        waited.map_err(|err| format!("With {:?}: {err}", self.memory()).into())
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

    /// The error of one that closed its output, and so ends, before `what`.
    pub(crate) async fn ended_before(&mut self, what: &str) -> crate::Error {
        match self.exit().await {
            Ok(status) => self.failed(&format!("ended ({status}) before {what}")),
            Err(err) => err,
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

    fn failed(&self, did: &str) -> crate::Error {
        failed(&self.name, &self.log, did)
    }
}

/// The error that the process `name` `did`, with the end of its log, at `path`.
pub(crate) fn failed(name: &str, path: &Path, did: &str) -> crate::Error {
    let log = std::fs::read(path).map(|log| String::from_utf8_lossy(&log).into_owned());
    let log = log.unwrap_or_else(|err| format!("not read: {err}"));
    let skipped = log.chars().count().saturating_sub(SHOWN);
    let end: String = log.chars().skip(skipped).collect();
    let path = path.display();
    format!("{name} {did}. Its log, {path}:\n{end}").into()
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
