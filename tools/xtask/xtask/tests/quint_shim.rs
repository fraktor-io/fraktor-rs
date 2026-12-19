// SPDX-License-Identifier: Apache-2.0
//! The quint shim of #1747 passes quint through unchanged and names how a failed quint ended.
#![cfg(unix)]

use std::{
  fs,
  io::{BufRead, BufReader, Write},
  os::unix::{fs::PermissionsExt, process::ExitStatusExt},
  path::Path,
  process::{Command, Output, Stdio},
};

const SHIM: &str = env!("CARGO_BIN_EXE_quint-shim");

fn shim_with(real: Option<&str>) -> tempfile::TempDir {
  let dir = tempfile::tempdir().expect("temporary directory");
  fs::copy(SHIM, dir.path().join("quint")).expect("copy the shim");
  if let Some(script) = real {
    let path = dir.path().join("quint-real");
    fs::write(&path, format!("#!/bin/sh\n{script}\n")).expect("write the stand-in");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("make the stand-in executable");
  }
  dir
}

fn run(dir: &Path, args: &[&str], stdin: &str) -> Output {
  let mut child = Command::new(dir.join("quint"))
    .args(args)
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .expect("start the shim");
  child.stdin.take().expect("stdin").write_all(stdin.as_bytes()).expect("write stdin");
  child.wait_with_output().expect("wait for the shim")
}

fn text(bytes: &[u8]) -> String {
  String::from_utf8_lossy(bytes).into_owned()
}

#[test]
fn a_passing_quint_is_passed_through_without_a_diagnostic() {
  let dir = shim_with(Some(r#"printf 'args:%s|' "$@"; printf 'in:'; cat; echo 'to stderr' >&2"#));
  let output = run(dir.path(), &["test", "spec.qnt", "--match", "^a b$"], "from stdin");
  assert_eq!(output.status.code(), Some(0));
  assert_eq!(text(&output.stdout), "args:test|args:spec.qnt|args:--match|args:^a b$|in:from stdin");
  assert_eq!(text(&output.stderr), "to stderr\n");
}

#[test]
fn a_non_zero_exit_keeps_its_code_and_names_it_with_the_stdout() {
  let dir = shim_with(Some("echo 'first line'; echo 'Tests failed'; echo 'error: own' >&2; exit 3"));
  let output = run(dir.path(), &[], "");
  assert_eq!(output.status.code(), Some(3));
  assert_eq!(text(&output.stdout), "first line\nTests failed\n");
  assert_eq!(
    text(&output.stderr),
    "error: own\nquint-shim: quint exited with code 3; stdout (24 bytes, last 24 shown): \"first line\\nTests failed\\n\"\n"
  );
}

#[test]
fn a_quint_killed_by_a_signal_is_named_and_the_signal_is_raised_again() {
  let dir = shim_with(Some("echo 'partial'; kill -KILL $$"));
  let output = run(dir.path(), &[], "");
  assert_eq!(output.status.signal(), Some(9), "the caller sees the same signal: {:?}", output.status);
  assert_eq!(text(&output.stdout), "partial\n");
  assert_eq!(
    text(&output.stderr),
    "quint-shim: quint was terminated by signal 9 (SIGKILL); stdout (8 bytes, last 8 shown): \"partial\\n\"\n"
  );
}

#[test]
fn only_the_end_of_a_long_stdout_is_quoted() {
  let dir = shim_with(Some("head -c 5000 /dev/zero | tr '\\0' 'a'; echo 'END'; exit 1"));
  let output = run(dir.path(), &[], "");
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(output.stdout.len(), 5004);
  let stderr = text(&output.stderr);
  assert!(
    stderr.starts_with("quint-shim: quint exited with code 1; stdout (5004 bytes, last 4096 shown): \"aaa"),
    "{stderr}"
  );
  assert!(stderr.ends_with("aEND\\n\"\n"), "{stderr}");
}

#[test]
fn a_missing_real_quint_fails_closed() {
  let dir = shim_with(None);
  let output = run(dir.path(), &["test"], "");
  assert_eq!(output.status.code(), Some(127));
  assert!(output.stdout.is_empty());
  let stderr = text(&output.stderr);
  assert!(stderr.starts_with("quint-shim: the real quint is missing: expected "), "{stderr}");
  assert!(stderr.trim_end().ends_with("/quint-real"), "{stderr}");
}

#[test]
fn a_quint_ended_by_sigterm_is_named_and_sigterm_is_raised_again() {
  let dir = shim_with(Some("kill -TERM $$"));
  let output = run(dir.path(), &[], "");
  assert_eq!(output.status.signal(), Some(15), "the caller sees the same signal: {:?}", output.status);
  assert_eq!(
    text(&output.stderr),
    "quint-shim: quint was terminated by signal 15 (SIGTERM); stdout (0 bytes, last 0 shown): \"\"\n"
  );
}

#[test]
fn a_real_quint_that_cannot_run_fails_closed() {
  let dir = shim_with(Some("exit 0"));
  fs::set_permissions(dir.path().join("quint-real"), fs::Permissions::from_mode(0o644)).expect("drop execute");
  let output = run(dir.path(), &[], "");
  assert_eq!(output.status.code(), Some(127));
  let stderr = text(&output.stderr);
  assert!(stderr.starts_with("quint-shim: cannot start "), "{stderr}");
  assert!(stderr.contains("quint-real: Permission denied"), "{stderr}");
}

#[test]
fn a_stdout_that_is_not_a_pipe_is_handed_to_quint_unchanged() {
  let dir = shim_with(Some("if [ -p /dev/stdout ]; then echo pipe; else echo not-a-pipe; fi; exit 4"));
  let out_path = dir.path().join("stdout.txt");
  let output = Command::new(dir.path().join("quint"))
    .stdin(Stdio::null())
    .stdout(fs::File::create(&out_path).expect("create the stdout file"))
    .stderr(Stdio::piped())
    .output()
    .expect("run the shim");
  assert_eq!(output.status.code(), Some(4));
  assert_eq!(fs::read_to_string(&out_path).expect("read the stdout file"), "not-a-pipe\n");
  assert_eq!(text(&output.stderr), "quint-shim: quint exited with code 4; stdout not captured (not a pipe)\n");
}

#[test]
fn a_stdout_that_is_a_pipe_reaches_quint_as_a_pipe() {
  let dir = shim_with(Some("if [ -p /dev/stdout ]; then echo pipe; else echo not-a-pipe; fi"));
  let output = run(dir.path(), &[], "");
  assert_eq!(output.status.code(), Some(0));
  assert_eq!(text(&output.stdout), "pipe\n");
}

#[test]
fn a_signal_to_the_shim_is_passed_on_to_quint() {
  let dir = shim_with(Some("echo $$; exec sleep 30"));
  let mut shim = Command::new(dir.path().join("quint"))
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .expect("start the shim");
  let mut line = String::new();
  BufReader::new(shim.stdout.take().expect("stdout")).read_line(&mut line).expect("read the pid of quint");
  let quint: libc::pid_t = line.trim().parse().expect("quint printed its pid");
  let shim_pid = libc::pid_t::try_from(shim.id()).expect("pid of the shim");
  // SAFETY: kill has no memory-safety preconditions; both pids belong to this test.
  assert_eq!(unsafe { libc::kill(shim_pid, libc::SIGTERM) }, 0);
  let output = shim.wait_with_output().expect("wait for the shim");
  // SAFETY: as above; signal 0 only asks whether the process still exists.
  let quint_alive = unsafe { libc::kill(quint, 0) } == 0;
  if quint_alive {
    // SAFETY: as above; removes the orphan this failure leaves behind.
    unsafe { libc::kill(quint, libc::SIGKILL) };
  }
  assert!(!quint_alive, "quint outlived the shim");
  assert_eq!(output.status.signal(), Some(15), "{:?}", output.status);
  assert!(
    text(&output.stderr).starts_with("quint-shim: quint was terminated by signal 15 (SIGTERM)"),
    "{}",
    text(&output.stderr)
  );
}

fn install(dir: &Path) -> Output {
  Command::new(SHIM).arg("--install").arg(dir).output().expect("run the installer")
}

#[test]
fn install_moves_quint_aside_and_refuses_to_run_twice() {
  let dir = tempfile::tempdir().expect("temporary directory");
  let quint = dir.path().join("quint");
  fs::write(&quint, "#!/bin/sh\necho real \"$@\"\n").expect("write the stand-in");
  fs::set_permissions(&quint, fs::Permissions::from_mode(0o755)).expect("make the stand-in executable");
  let first = install(dir.path());
  assert_eq!(first.status.code(), Some(0), "{}", text(&first.stderr));
  assert_eq!(fs::read(&quint).expect("read quint"), fs::read(SHIM).expect("read the shim"));
  assert_eq!(text(&run(dir.path(), &["--version"], "").stdout), "real --version\n");
  let second = install(dir.path());
  assert_eq!(second.status.code(), Some(1));
  assert!(
    text(&second.stderr).contains("quint-real exists, so the shim is already installed"),
    "{}",
    text(&second.stderr)
  );
  assert_eq!(text(&run(dir.path(), &["--version"], "").stdout), "real --version\n");
}

#[test]
fn install_refuses_a_quint_that_is_already_the_shim() {
  let dir = shim_with(None);
  let output = install(dir.path());
  assert_eq!(output.status.code(), Some(1));
  assert!(text(&output.stderr).contains("quint is already the shim"), "{}", text(&output.stderr));
  assert!(!dir.path().join("quint-real").exists());
}

#[test]
fn install_without_a_directory_is_a_usage_error() {
  let output = Command::new(SHIM).output().expect("run the installer");
  assert_eq!(output.status.code(), Some(2));
  assert_eq!(text(&output.stderr), "usage: quint-shim --install <directory holding quint>\n");
}
