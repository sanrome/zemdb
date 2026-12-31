use super::*;

fn sh(dir: &tempfile::TempDir, script: &str) -> Process {
    let mut command = command("sh");
    command.args(["-c", script]);
    Process::start("sh", command, dir.path().join("sh.log")).unwrap()
}

#[tokio::test]
async fn a_process_that_ends_with_an_error_fails_with_its_code_and_its_log() {
    let dir = tempfile::tempdir().unwrap();
    let ended = sh(&dir, "echo the reason; exit 3").wait().await;
    let err = ended.unwrap_err().to_string();
    assert!(err.contains("exit status: 3"), "{err}");
    assert!(err.contains("the reason"), "{err}");
}

#[tokio::test]
async fn a_process_that_ends_well_passes_unless_its_log_has_a_panic() {
    let dir = tempfile::tempdir().unwrap();
    sh(&dir, "echo fine").wait().await.unwrap();
    let panicked = sh(&dir, "echo \"thread 'x' panicked at y\" >&2")
        .wait()
        .await;
    let err = panicked.unwrap_err().to_string();
    assert!(err.contains("panicked at y"), "{err}");
}

#[tokio::test]
async fn a_process_that_ended_by_itself_cannot_be_stopped_or_killed() {
    // One that a test believes alive and is not fails the test, whatever its exit code.
    let dir = tempfile::tempdir().unwrap();
    let ended = |mut process: Process| async move {
        process.child.wait().unwrap();
        process
    };
    let err = ended(sh(&dir, "exit 0")).await.stop().await.unwrap_err();
    assert!(err.to_string().contains("exit status: 0"), "{err}");
    let err = ended(sh(&dir, "exit 0")).await.kill().unwrap_err();
    assert!(err.to_string().contains("exit status: 0"), "{err}");
}

#[tokio::test]
async fn a_process_that_ends_while_it_is_waited_for_fails_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut process = sh(&dir, "echo no room; exit 1");
    let never = process.until("it is ready", || async { false }).await;
    let err = never.unwrap_err().to_string();
    assert!(err.contains("before it is ready"), "{err}");
    assert!(err.contains("no room"), "{err}");
}

#[tokio::test]
async fn a_process_dropped_is_dead() {
    let dir = tempfile::tempdir().unwrap();
    let process = sh(&dir, "exec sleep 600");
    let pid = process.pid();
    assert!(alive(pid));
    drop(process);
    assert!(!alive(pid));
}

#[tokio::test(start_paused = true)]
async fn a_condition_that_hangs_and_a_process_that_does_not_end_reach_the_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let mut process = sh(&dir, "exec sleep 600");
    let never = process.until("it is ready", std::future::pending).await;
    let err = never.unwrap_err().to_string();
    assert!(err.contains("not it is ready in 60s"), "{err}");
    let err = process.wait().await.unwrap_err().to_string();
    assert!(err.contains("did not end in 60s"), "{err}");
}

#[tokio::test]
async fn a_process_killed_fails_if_its_log_has_a_panic() {
    let dir = tempfile::tempdir().unwrap();
    let mut process = sh(&dir, "echo \"thread 'x' panicked at y\"; exec sleep 600");
    let log = process.log_path();
    let written = || async { std::fs::read_to_string(&log).unwrap().ends_with('\n') };
    process.until("it wrote", written).await.unwrap();
    let err = process.kill().unwrap_err().to_string();
    assert!(err.contains("panicked at y"), "{err}");
}

#[tokio::test]
async fn a_process_does_not_inherit_the_environment() {
    // Cargo gives its variables to the process of the tests.
    assert!(std::env::vars().any(|(name, _)| name.starts_with("CARGO")));
    let dir = tempfile::tempdir().unwrap();
    let mut process = sh(&dir, "env");
    process.ends().await.unwrap();
    let env = process.log().unwrap();
    // Those that the shell sets by itself, too.
    let known = |name| KEPT.contains(&name) || ["PWD", "OLDPWD", "SHLVL", "_"].contains(&name);
    let mut names = env.lines().filter_map(|line| line.split('=').next());
    assert!(env.contains("PATH=") && names.all(known), "{env}");
}

#[tokio::test]
async fn the_memory_of_a_process_is_what_it_holds_now_and_the_most_that_it_held() {
    const TAKEN: u64 = 32 << 20;
    let dir = tempfile::tempdir().unwrap();
    let go = dir.path().join("go");
    assert!(Command::new("mkfifo").arg(&go).status().unwrap().success());
    // It takes 32 MiB, gives them back once it is told to, and waits.
    let take = format!("taken=$(head -c {TAKEN} /dev/zero | tr '\\0' a)");
    let wait = format!("read -r _ < {}", go.display());
    let mut process = sh(&dir, &format!("{take}; {wait}; taken=; {wait}"));
    let holds = process.until_memory("it holds it", |memory| memory.now >= TAKEN);
    holds.await.unwrap();
    std::fs::write(&go, "\n").unwrap();
    let gave = process.until_memory("it gave it back", |memory| memory.now < TAKEN / 2);
    gave.await.unwrap();
    let memory = process.memory().unwrap();
    assert!(memory.now > 0 && memory.now < TAKEN / 2, "{memory:?}");
    assert!(memory.peak >= TAKEN, "{memory:?}");
    assert!(memory.reserved > memory.peak, "{memory:?}");
}

#[tokio::test(start_paused = true)]
async fn a_memory_that_does_not_come_reaches_the_deadline_and_says_what_there_is() {
    let dir = tempfile::tempdir().unwrap();
    let mut process = sh(&dir, "exec sleep 600");
    let never = process.until_memory("it grew", |memory| memory.now > 1 << 40);
    let err = never.await.unwrap_err().to_string();
    assert!(err.contains("not it grew in 60s"), "{err}");
    assert!(err.contains("Memory { now: "), "{err}");
}

#[tokio::test]
async fn a_process_that_ended_has_no_memory() {
    let dir = tempfile::tempdir().unwrap();
    let mut process = sh(&dir, "exit 0");
    process.exit().await.unwrap();
    assert!(process.memory().is_err());
}
