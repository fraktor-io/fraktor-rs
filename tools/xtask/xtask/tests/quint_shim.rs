// SPDX-License-Identifier: Apache-2.0
//! The quint shim of #1747 passes quint through unchanged and names how a failed quint ended.
#![cfg(unix)]

use std::{
  ffi::OsStr,
  fs,
  io::{BufRead, BufReader, Write},
  os::unix::{fs::PermissionsExt, process::ExitStatusExt},
  path::Path,
  process::{Command, Output, Stdio},
};

const SHIM: &str = env!("CARGO_BIN_EXE_quint-shim");

fn shim_with(real: Option<&str>) -> tempfile::TempDir {
  let dir = tempfile::tempdir().expect("temporary directory");
  in_child_process(r#"cp "$1" "$2" && chmod 755 "$2""#, SHIM.as_ref(), &dir.path().join("quint"));
  if let Some(script) = real {
    write_executable(&dir.path().join("quint-real"), &format!("#!/bin/sh\n{script}\n"));
  }
  dir
}

fn write_executable(path: &Path, content: &str) {
  in_child_process(r#"printf '%s' "$1" > "$2" && chmod 755 "$2""#, content.as_ref(), path);
}

/// Writes executables from a short-lived child process, so that this test process never holds a
/// writable descriptor that another test thread's child could inherit before the file runs
/// (ETXTBSY on Linux, as fixed for the gh stub in #1678).
fn in_child_process(script: &str, from: &OsStr, to: &Path) {
  let status = Command::new("/bin/sh").args(["-c", script, "sh"]).arg(from).arg(to).status().expect("run /bin/sh");
  assert!(status.success(), "cannot create {}", to.display());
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
  let dir = shim_with(Some("echo $$; exec sleep 30 >/dev/null 2>&1"));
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
  write_executable(&quint, "#!/bin/sh\necho real \"$@\"\n");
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

#[test]
fn a_reader_that_closes_first_ends_the_shim_with_sigpipe() {
  let dir = shim_with(Some("echo a; read go; echo b; echo c"));
  let mut head =
    Command::new("head").arg("-n1").stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().expect("start head");
  let mut shim = Command::new(dir.path().join("quint"))
    .stdin(Stdio::piped())
    .stdout(Stdio::from(head.stdin.take().expect("stdin of head")))
    .stderr(Stdio::piped())
    .spawn()
    .expect("start the shim");
  let head = head.wait_with_output().expect("wait for head");
  assert_eq!(text(&head.stdout), "a\n");
  shim.stdin.take().expect("stdin").write_all(b"go\n").expect("let quint go on");
  let output = shim.wait_with_output().expect("wait for the shim");
  assert_eq!(output.status.signal(), Some(13), "{:?}", output.status);
  let stderr = text(&output.stderr);
  assert!(stderr.starts_with("quint-shim: quint "), "{stderr}");
  assert!(stderr.contains("writing stdout failed: Broken pipe"), "{stderr}");
}

#[test]
fn records_runtime_evidence_for_quint_run_with_literal_and_template_itf() {
  let repo = tempfile::tempdir().expect("repo dir");
  let spec_dir = repo.path().join("crates/demo/specs");
  fs::create_dir_all(&spec_dir).expect("create spec dir");
  let spec_file = spec_dir.join("demo.qnt");
  fs::write(&spec_file, "module demo {}\n").expect("write spec");
  let itf_file = repo.path().join("trace.itf.json");
  let seq_dir = repo.path().join("seq_traces");
  fs::create_dir_all(&seq_dir).expect("create seq dir");
  let evidence = repo.path().join("evidence.jsonl");

  let script = format!("printf '{{\"states\":[{{}},{{}}]}}' > '{}'", itf_file.display());
  let dir = shim_with(Some(&script));
  let output = Command::new(dir.path().join("quint"))
    .current_dir(repo.path())
    .env("FRAKTOR_MBT_TRACE_EVIDENCE", &evidence)
    .env("FRAKTOR_REPO_ROOT", repo.path())
    .env("FRAKTOR_MBT_TEST_NAME", "demo_mbt_test::matches_quint")
    .args(["run", "crates/demo/specs/demo.qnt", "--out-itf"])
    .arg(&itf_file)
    .output()
    .expect("run shim");
  assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));

  let seq_script = format!(
    "printf '{{\"states\":[{{}},{{}}]}}' > '{}/run_0.itf.json'\nprintf '{{\"states\":[{{}},{{}},{{}}]}}' > '{}/run_1.itf.json'",
    seq_dir.display(),
    seq_dir.display()
  );
  let seq_shim = shim_with(Some(&seq_script));
  let seq_output = Command::new(seq_shim.path().join("quint"))
    .current_dir(repo.path())
    .env("FRAKTOR_MBT_TRACE_EVIDENCE", &evidence)
    .env("FRAKTOR_REPO_ROOT", repo.path())
    .env("FRAKTOR_MBT_TEST_NAME", "demo_mbt_test::rejects_mutant")
    .args(["test", "crates/demo/specs/demo.qnt", &format!("--out-itf={}/run_{{seq}}.itf.json", seq_dir.display())])
    .output()
    .expect("run seq shim");
  assert_eq!(seq_output.status.code(), Some(0), "{}", text(&seq_output.stderr));

  let lines: Vec<serde_json::Value> = fs::read_to_string(&evidence)
    .expect("read evidence")
    .lines()
    .map(|line| serde_json::from_str(line).expect("parse evidence line"))
    .collect();
  assert_eq!(lines.len(), 2);
  assert_eq!(lines[0]["spec"], "crates/demo/specs/demo.qnt");
  assert_eq!(lines[0]["test"], "demo_mbt_test::matches_quint");
  assert_eq!(lines[0]["steps"], 2);
  assert_eq!(lines[0]["exit_code"], 0);
  assert_eq!(lines[0]["mode"], "quint-connect");
  assert_eq!(lines[1]["spec"], "crates/demo/specs/demo.qnt");
  assert_eq!(lines[1]["test"], "demo_mbt_test::rejects_mutant");
  assert_eq!(lines[1]["steps"], 5);
}

#[test]
fn skips_evidence_for_validation_only_calls_without_out_itf() {
  let repo = tempfile::tempdir().expect("repo dir");
  let spec_file = repo.path().join("demo.qnt");
  fs::write(&spec_file, "module demo {}\n").expect("write spec");
  let evidence = repo.path().join("evidence.jsonl");
  let dir = shim_with(Some("exit 0"));

  let run_no_itf = Command::new(dir.path().join("quint"))
    .current_dir(repo.path())
    .env("FRAKTOR_MBT_TRACE_EVIDENCE", &evidence)
    .env("FRAKTOR_REPO_ROOT", repo.path())
    .args(["run", "demo.qnt", "--main", "demo", "--invariant=history", "--max-steps=2"])
    .output()
    .expect("run validation-only quint run without --out-itf");
  assert_eq!(run_no_itf.status.code(), Some(0), "{}", text(&run_no_itf.stderr));
  assert!(!evidence.exists(), "validation-only quint run must not write evidence");

  let test_no_itf = Command::new(dir.path().join("quint"))
    .current_dir(repo.path())
    .env("FRAKTOR_MBT_TRACE_EVIDENCE", &evidence)
    .env("FRAKTOR_REPO_ROOT", repo.path())
    .args(["test", "demo.qnt"])
    .output()
    .expect("run validation-only quint test without --out-itf");
  assert_eq!(test_no_itf.status.code(), Some(0), "{}", text(&test_no_itf.stderr));
  assert!(!evidence.exists(), "validation-only quint test must not write evidence");

  let existing_line = "{\"spec\":\"demo.qnt\",\"steps\":3,\"exit_code\":0,\"mode\":\"quint-connect\"}\n";
  fs::write(&evidence, existing_line).expect("seed valid evidence");
  let second_no_itf = Command::new(dir.path().join("quint"))
    .current_dir(repo.path())
    .env("FRAKTOR_MBT_TRACE_EVIDENCE", &evidence)
    .env("FRAKTOR_REPO_ROOT", repo.path())
    .args(["run", "demo.qnt", "--invariant=history"])
    .output()
    .expect("run validation-only quint run alongside existing evidence");
  assert_eq!(second_no_itf.status.code(), Some(0), "{}", text(&second_no_itf.stderr));
  assert_eq!(fs::read_to_string(&evidence).expect("read evidence"), existing_line);
}

#[test]
fn records_zero_steps_for_empty_out_itf_and_fails_closed_on_evidence_errors() {
  let repo = tempfile::tempdir().expect("repo dir");
  let spec_file = repo.path().join("demo.qnt");
  fs::write(&spec_file, "module demo {}\n").expect("write spec");
  let empty_itf = repo.path().join("empty.itf.json");
  let evidence = repo.path().join("evidence.jsonl");

  let empty_script = format!("printf '{{\"states\":[]}}' > '{}'", empty_itf.display());
  let empty_dir = shim_with(Some(&empty_script));
  let zero_steps = Command::new(empty_dir.path().join("quint"))
    .current_dir(repo.path())
    .env("FRAKTOR_MBT_TRACE_EVIDENCE", &evidence)
    .env("FRAKTOR_REPO_ROOT", repo.path())
    .env_remove("FRAKTOR_MBT_TEST_NAME")
    .args(["run", "demo.qnt", "--out-itf"])
    .arg(&empty_itf)
    .output()
    .expect("run shim with empty --out-itf");
  assert_eq!(zero_steps.status.code(), Some(0), "{}", text(&zero_steps.stderr));
  let line: serde_json::Value =
    serde_json::from_str(fs::read_to_string(&evidence).expect("read evidence").trim()).expect("parse json");
  assert_eq!(line["spec"], "demo.qnt");
  assert!(line.get("test").is_none(), "unset FRAKTOR_MBT_TEST_NAME must not fabricate a test field: {line}");
  assert_eq!(line["steps"], 0);
  assert_eq!(line["exit_code"], 0);
  assert_eq!(line["mode"], "quint-connect");

  let noop_dir = shim_with(Some("exit 0"));
  let missing_itf = Command::new(noop_dir.path().join("quint"))
    .current_dir(repo.path())
    .env("FRAKTOR_MBT_TRACE_EVIDENCE", &evidence)
    .env("FRAKTOR_REPO_ROOT", repo.path())
    .args(["run", "demo.qnt", "--out-itf"])
    .arg(repo.path().join("missing.itf.json"))
    .output()
    .expect("run shim with missing itf");
  assert_ne!(missing_itf.status.code(), Some(0));
  assert!(
    text(&missing_itf.stderr).contains("expected ITF output file does not exist"),
    "{}",
    text(&missing_itf.stderr)
  );

  let bad_evidence = Command::new(empty_dir.path().join("quint"))
    .current_dir(repo.path())
    .env("FRAKTOR_MBT_TRACE_EVIDENCE", repo.path().join("no-such-dir/evidence.jsonl"))
    .env("FRAKTOR_REPO_ROOT", repo.path())
    .args(["run", "demo.qnt", "--out-itf"])
    .arg(&empty_itf)
    .output()
    .expect("run shim with unwritable evidence path");
  assert_ne!(bad_evidence.status.code(), Some(0));
  assert!(text(&bad_evidence.stderr).contains("cannot record trace evidence"), "{}", text(&bad_evidence.stderr));
}
