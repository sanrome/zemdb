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
