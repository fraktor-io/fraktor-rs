// SPDX-License-Identifier: Apache-2.0
//! The quint shim of #1747 passes quint through unchanged and names how a failed quint ended.
#![cfg(unix)]

use std::{
  fs,
  io::Write,
  os::unix::{fs::PermissionsExt, process::ExitStatusExt},
  path::Path,
  process::{Command, Output, Stdio},
};

fn shim_with(real: Option<&str>) -> tempfile::TempDir {
  let dir = tempfile::tempdir().expect("temporary directory");
  fs::copy(env!("CARGO_BIN_EXE_quint-shim"), dir.path().join("quint")).expect("copy the shim");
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
