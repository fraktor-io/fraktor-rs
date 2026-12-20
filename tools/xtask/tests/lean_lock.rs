// SPDX-License-Identifier: Apache-2.0
//! End-to-end tests of `tools/lean/scripts/build.sh` and `xtask lean-lock` (#2079, #1697, #632).

#![cfg(unix)]

use std::{
  fs::{self, File},
  io::Read,
  os::unix::fs::PermissionsExt,
  path::Path,
  process::{Command, Stdio},
  thread,
  time::Duration,
};

#[path = "lean_lock/harness.rs"]
mod harness;

use harness::{
  hold_flock_exclusive, is_alive_non_zombie, read_pid, real_ps, send_signal, spawn_zombie_in_group,
  strip_lean_block_comments, try_flock_exclusive, wait_until, PgidGuard, PidGuard, ScratchLean,
};

const BUILD_SH: &str = include_str!("../../lean/scripts/build.sh");

fn repo_root() -> std::path::PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").canonicalize().unwrap()
}

#[test]
fn lake_runs_directly_without_heavy_queue() {
  let h = ScratchLean::new();
  let out = h.build(&["lake", "build", "RoundUp"], &[]);
  assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
  assert_eq!(h.calls(), vec!["lake build RoundUp"]);
}

#[test]
fn one_file_runs_directly_too() {
  let h = ScratchLean::new();
  let out = h.build(&["lake", "env", "lean", "Proof.lean"], &[]);
  assert_eq!(out.status.code(), Some(0));
  assert_eq!(h.calls(), vec!["lake env lean Proof.lean"]);
}

#[test]
fn charon_aeneas_and_run_run_directly() {
  let h = ScratchLean::new();
  let aeneas = h.lean.join(".aeneas");
  fs::create_dir_all(&aeneas).unwrap();
  for name in ["charon", "aeneas"] {
    let path = aeneas.join(name);
    fs::write(&path, h.recorder(name)).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
  }
  h.fake("recorded", &h.recorder("recorded"));
  for args in [&["charon", "version"][..], &["aeneas", "-backend", "lean"][..], &["run", "recorded", "x"][..]] {
    assert_eq!(h.build(args, &[]).status.code(), Some(0));
  }
  assert_eq!(h.calls(), vec!["charon version", "aeneas -backend lean", "recorded x"]);
}

#[test]
fn a_second_run_waits_for_the_first() {
  let h = ScratchLean::new();
  let release = h.root.join("release");
  h.fake(
    "blocking",
    &format!(
      "#!/bin/sh\necho \"start $1\" >> \"{}\"\nwhile [ ! -e \"{}\" ]; do sleep 0.05; done\necho \"end $1\" >> \"{}\"\n",
      h.log.display(),
      release.display(),
      h.log.display()
    ),
  );
  let mut first = h.spawn_build(&["run", "blocking", "1"], &[], Stdio::null());
  wait_until(Duration::from_secs(30), "the first run never started its command", || {
    h.calls() == vec!["start 1".to_owned()]
  });
  let waiting = h.root.join("second.err");
  let err_file = File::create(&waiting).unwrap();
  let mut second = h.spawn_build(&["run", "blocking", "2"], &[], Stdio::from(err_file));
  wait_until(Duration::from_secs(30), "the second run did nothing", || {
    let text = fs::read_to_string(&waiting).unwrap_or_default();
    text.contains("waiting") || h.calls().iter().any(|c| c == "start 2")
  });
  assert_eq!(h.calls(), vec!["start 1"], "the second run started while the first held the lock");
  assert!(fs::read_to_string(&waiting).unwrap().contains("waiting for it to finish"));
  fs::write(&release, "").unwrap();
  assert_eq!(first.wait_status(Duration::from_secs(30), "first run timed out").code(), Some(0));
  assert_eq!(second.wait_status(Duration::from_secs(30), "second run timed out").code(), Some(0));
  assert_eq!(h.calls(), vec!["start 1", "end 1", "start 2", "end 2"]);
}

#[test]
fn a_process_the_run_leaves_behind_does_not_keep_the_lock() {
  let h = ScratchLean::new();
  let pid_file = h.root.join("left.pid");
  let cmd = format!("sleep 300 >/dev/null 2>&1 & echo $! > \"{}\"", pid_file.display());
  assert_eq!(h.build(&["run", "sh", "-c", &cmd], &[]).status.code(), Some(0));
  let _guard = PidGuard(read_pid(&pid_file).expect("left.pid written"));
  try_flock_exclusive(&h.lock).expect("lock must be released even when a detached background process survives");
}

#[test]
fn a_signal_to_the_run_reaches_every_process_it_started() {
  let h = ScratchLean::new();
  let pid_file = h.root.join("inner.pid");
  let cmd = format!("sleep 300 >/dev/null 2>&1 & echo $! > \"{}\"; wait", pid_file.display());
  let mut run = h.spawn_build(&["run", "sh", "-c", &cmd], &[], Stdio::null());
  wait_until(Duration::from_secs(30), "the run never started its inner process", || read_pid(&pid_file).is_some());
  let inner = read_pid(&pid_file).unwrap();
  let _guard = PidGuard(inner);
  send_signal(run.id(), libc::SIGTERM);
  let _status = run.wait_status(Duration::from_secs(30), "run did not exit after SIGTERM");
  wait_until(Duration::from_secs(30), "the inner process outlived the run", || !is_alive_non_zombie(inner));
}

#[test]
fn a_cancelled_run_keeps_the_lock_until_its_workers_stop() {
  let h = ScratchLean::new();
  let started = h.root.join("worker.started");
  h.fake(
    "slow-worker",
    &format!(
      "#!/bin/sh\ntrap 'sleep 1; echo stopped >> \"{}\"; exit 0' TERM\ntouch \"{}\"\nwhile :; do sleep 0.1; done\n",
      h.log.display(),
      started.display()
    ),
  );
  let mut run = h.spawn_build(&["run", "sh", "-c", "slow-worker & wait"], &[], Stdio::null());
  wait_until(Duration::from_secs(30), "the worker never started", || started.exists());
  send_signal(run.id(), libc::SIGTERM);
  let _status = run.wait_status(Duration::from_secs(30), "run did not exit after worker stopped");
  assert_eq!(h.calls(), vec!["stopped"], "the run released the lock before its worker stopped");
}

#[test]
fn a_leader_that_ignores_the_signal_is_killed_after_the_grace_period() {
  let h = ScratchLean::new();
  let pid_file = h.root.join("leader.pid");
  let cmd = format!("trap '' TERM; echo $$ > \"{}\"; while :; do sleep 0.1; done", pid_file.display());
  let mut run = h.spawn_build(&["run", "sh", "-c", &cmd], &[("FRAKTOR_LEAN_CANCEL_SECONDS", "1")], Stdio::null());
  wait_until(Duration::from_secs(30), "the leader never started", || read_pid(&pid_file).is_some());
  let leader = read_pid(&pid_file).unwrap();
  let _guard = PgidGuard(leader);
  send_signal(run.id(), libc::SIGTERM);
  let status = run.wait_status(Duration::from_secs(30), "leader was not killed after grace period");
  assert_eq!(status.code(), Some(128 + libc::SIGKILL));
  assert!(!is_alive_non_zombie(leader), "the run released the lock while its leader still ran");
}

#[test]
fn a_zombie_left_in_the_group_does_not_keep_the_lock() {
  let h = ScratchLean::new();
  let pid_file = h.root.join("leader.pid");
  let cmd = format!("echo $$ > \"{}\"; while :; do sleep 0.1; done", pid_file.display());
  let mut run = h.spawn_build(&["run", "sh", "-c", &cmd], &[], Stdio::null());
  wait_until(Duration::from_secs(30), "the leader never started", || read_pid(&pid_file).is_some());
  let group = read_pid(&pid_file).unwrap();
  let _pgid_guard = PgidGuard(group);
  let zombie = spawn_zombie_in_group(group);
  wait_until(Duration::from_secs(30), "the zombie never exited", || !is_alive_non_zombie(zombie.id()));
  send_signal(run.id(), libc::SIGTERM);
  let status = run.wait_status(Duration::from_secs(20), "zombie kept the lock");
  assert_eq!(status.code(), Some(128 + libc::SIGTERM));
}

#[test]
fn an_invalid_grace_period_starts_nothing() {
  let h = ScratchLean::new();
  let out = h.build(&["lake", "build"], &[("FRAKTOR_LEAN_CANCEL_SECONDS", "30s")]);
  assert_eq!(out.status.code(), Some(2));
  assert!(String::from_utf8_lossy(&out.stderr).contains("FRAKTOR_LEAN_CANCEL_SECONDS"));
  assert!(h.calls().is_empty());
}

#[test]
fn a_failed_process_listing_keeps_the_lock() {
  let h = ScratchLean::new();
  h.fake("ps", "#!/bin/sh\nexit 1\n");
  let started = h.root.join("worker.started");
  h.fake(
    "slow-worker",
    &format!(
      "#!/bin/sh\ntrap 'sleep 1; echo stopped >> \"{}\"; exit 0' TERM\ntouch \"{}\"\nwhile :; do sleep 0.1; done\n",
      h.log.display(),
      started.display()
    ),
  );
  let mut run = h.spawn_build(&["run", "sh", "-c", "slow-worker & wait"], &[], Stdio::null());
  wait_until(Duration::from_secs(30), "the worker never started", || started.exists());
  send_signal(run.id(), libc::SIGTERM);
  let _status = run.wait_status(Duration::from_secs(30), "run did not exit");
  assert_eq!(h.calls(), vec!["stopped"], "the run released the lock before its worker stopped");
}

#[test]
fn a_group_that_outlives_sigkill_releases_the_lock_with_a_warning() {
  let h = ScratchLean::new();
  let pid_file = h.root.join("leader.pid");
  h.fake("ps", &format!("#!/bin/sh\necho \"$(cat \"{}\") S\"\n", pid_file.display()));
  let cmd = format!("echo $$ > \"{}\"; while :; do sleep 0.1; done", pid_file.display());
  let mut run = h.spawn_build(&["run", "sh", "-c", &cmd], &[("FRAKTOR_LEAN_CANCEL_SECONDS", "1")], Stdio::piped());
  wait_until(Duration::from_secs(30), "the leader never started", || read_pid(&pid_file).is_some());
  let _guard = PgidGuard(read_pid(&pid_file).unwrap());
  send_signal(run.id(), libc::SIGTERM);
  let status = run.wait_status(Duration::from_secs(40), "run did not force-release after SIGKILL");
  assert_eq!(status.code(), Some(128 + libc::SIGTERM));
  let mut stderr = String::new();
  run.take_stderr().unwrap().read_to_string(&mut stderr).unwrap();
  assert!(stderr.contains("still shows after SIGKILL"), "unexpected stderr: {stderr}");
}

#[test]
fn a_nested_entry_does_not_wait_for_itself() {
  let h = ScratchLean::new();
  let build = h.lean.join("scripts/build.sh");
  let script = format!("bash \"{}\" holds-lock && bash \"{}\" lake build", build.display(), build.display());
  let out = h.build(&["run", "sh", "-c", &script], &[]);
  assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
  assert_eq!(h.calls(), vec!["lake build"]);
}

#[test]
fn the_lock_is_released_when_the_holder_fails() {
  let h = ScratchLean::new();
  h.fake("failing", "#!/bin/sh\nexit 3\n");
  assert_eq!(h.build(&["run", "failing"], &[]).status.code(), Some(3));
  let out = h.build(&["lake", "build"], &[]);
  assert_eq!(out.status.code(), Some(0));
  assert!(!String::from_utf8_lossy(&out.stderr).contains("waiting"));
}

#[test]
fn github_actions_takes_no_lock() {
  let h = ScratchLean::new();
  let _held = hold_flock_exclusive(&h.lock);
  let out = h.build(&["lake", "build"], &[("GITHUB_ACTIONS", "true")]);
  assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
  assert_eq!(h.calls(), vec!["lake build"]);
}

#[test]
fn the_default_lock_is_shared_across_repositories() {
  let h = ScratchLean::new();
  let home = h.root.join("home");
  let mut cmd = h.build_command(&["lake", "build"], &[]);
  cmd.env_remove("FRAKTOR_LEAN_LOCK_FILE").env("HOME", &home);
  let out = cmd.output().unwrap();
  assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
  assert!(home.join(".cache/lean/lean.lock").is_file());
}

#[test]
fn holds_lock_subcommand() {
  let h = ScratchLean::new();
  assert_eq!(h.build(&["holds-lock"], &[]).status.code(), Some(1));
  assert_eq!(h.build(&["holds-lock"], &[("GITHUB_ACTIONS", "true")]).status.code(), Some(0));
  let build = h.lean.join("scripts/build.sh");
  let build_str = build.to_str().unwrap();
  assert_eq!(h.build(&["run", "bash", build_str, "holds-lock"], &[]).status.code(), Some(0));
  assert_eq!(h.xtask_lock_command(&["holds-lock"], &[]).output().unwrap().status.code(), Some(1));
  assert_eq!(
    h.xtask_lock_command(&["holds-lock"], &[("GITHUB_ACTIONS", "true")]).output().unwrap().status.code(),
    Some(0)
  );
}

#[test]
fn lake_reconfigures_once_after_the_target_files_change() {
  let h = ScratchLean::new();
  let github = [("GITHUB_ACTIONS", "true")];
  fs::write(h.lean.join("targets/TokenBucket.json"), "{}\n").unwrap();
  h.build(&["lake", "build", "TokenBucket"], &github);
  h.build(&["lake", "build", "TokenBucket"], &github);
  fs::write(h.lean.join("targets/TokenBucket.json"), "{\"default_target\": false}\n").unwrap();
  h.build(&["lake", "build"], &github);
  assert_eq!(h.calls(), vec![
    "lake -R env true",
    "lake build TokenBucket",
    "lake build TokenBucket",
    "lake -R env true",
    "lake build",
  ]);
}

#[test]
fn a_failed_reconfigure_keeps_reconfiguring() {
  let h = ScratchLean::new();
  let github = [("GITHUB_ACTIONS", "true")];
  fs::write(h.lean.join("targets/TokenBucket.json"), "{}\n").unwrap();
  h.fake("lake", &format!("{}exit 1\n", h.recorder("lake")));
  assert_eq!(h.build(&["lake", "build"], &github).status.code(), Some(1));
  h.fake("lake", &h.recorder("lake"));
  h.build(&["lake", "build"], &github);
  h.build(&["lake", "build"], &github);
  assert_eq!(h.calls(), vec!["lake -R env true", "lake -R env true", "lake build", "lake build"]);
}

#[test]
fn the_reconfigure_is_of_tools_lean_whatever_the_command() {
  let h = ScratchLean::new();
  let github = [("GITHUB_ACTIONS", "true")];
  h.fake("lake", &format!("#!/bin/sh\necho \"lake $* @$(pwd -P)\" >> \"{}\"\n", h.log.display()));
  let here = h.lean.canonicalize().unwrap();
  let root_str = h.root.to_str().unwrap();
  let cases: [&[&str]; 4] = [&["--help"], &["build", "--help=true"], &["build", "--dir", root_str], &["--version"]];
  let mut expected = Vec::new();
  for args in cases {
    fs::write(h.lean.join("targets/TokenBucket.json"), format!("{{\"case\": \"{}\"}}\n", args.join(" "))).unwrap();
    let mut full = vec!["lake"];
    full.extend_from_slice(args);
    h.build(&full, &github);
    expected.push(format!("lake -R env true @{}", here.display()));
    expected.push(format!("lake {} @{}", args.join(" "), here.display()));
  }
  assert_eq!(h.calls(), expected);
}

#[test]
fn there_is_no_single_file_exception() {
  let h = ScratchLean::new();
  let proof = h.lean.join("Proof.lean");
  let out = h.build(&["single-file", proof.to_str().unwrap()], &[]);
  assert_eq!(out.status.code(), Some(2));
  assert!(h.calls().is_empty());
}

#[test]
fn rapid_startup_sigterm_never_orphans_descendants() {
  let h = ScratchLean::new();
  for (iter, delay_ms) in [0u64, 0, 1, 2, 5, 10, 20, 40].into_iter().enumerate() {
    let pid_file = h.root.join(format!("rapid-{iter}.pid"));
    let cmd = format!("sleep 300 >/dev/null 2>&1 & echo $! > \"{}\"; wait", pid_file.display());
    let mut run = harness::ChildGuard::new(
      h.xtask_lock_command(&["run", "--", "sh", "-c", &cmd], &[])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap(),
    );
    if delay_ms > 0 {
      thread::sleep(Duration::from_millis(delay_ms));
    }
    send_signal(run.id(), libc::SIGTERM);
    let _status = run.wait_status(Duration::from_secs(30), "rapid startup run did not terminate");
    if let Some(inner) = read_pid(&pid_file) {
      let _guard = PidGuard(inner);
      wait_until(Duration::from_secs(10), "rapid startup SIGTERM left an orphaned descendant", || {
        !is_alive_non_zombie(inner)
      });
    }
    try_flock_exclusive(&h.lock).expect("lock must be released after rapid startup SIGTERM");
  }
}

#[test]
fn cancellation_polling_uses_bounded_exponential_backoff() {
  let h = ScratchLean::new();
  let started = h.root.join("worker.started");
  let ps_count = h.root.join("ps.count");
  h.fake("ps", &format!("#!/bin/sh\necho x >> \"{}\"\nexec {} \"$@\"\n", ps_count.display(), real_ps()));
  h.fake(
    "slow-worker",
    &format!(
      "#!/bin/sh\ntrap 'sleep 2; echo stopped >> \"{}\"; exit 0' TERM\ntouch \"{}\"\nwhile :; do sleep 0.1; done\n",
      h.log.display(),
      started.display()
    ),
  );
  let mut run = h.spawn_build(&["run", "sh", "-c", "slow-worker & wait"], &[], Stdio::null());
  wait_until(Duration::from_secs(30), "the worker never started", || started.exists());
  send_signal(run.id(), libc::SIGTERM);
  let _status = run.wait_status(Duration::from_secs(30), "run did not exit");
  assert_eq!(h.calls(), vec!["stopped"]);
  let polls = fs::read_to_string(&ps_count).unwrap_or_default().lines().count();
  // Over a 2s wait, bounded 10ms->250ms backoff polls ~12-13 times (vs ~20 at fixed 100ms or ~40 at
  // 50ms).
  assert!((4..=16).contains(&polls), "expected bounded exponential backoff poll count in 4..=16, got {polls}");
}

#[test]
fn build_sh_has_no_inline_python_and_resolves_xtask_in_repo() {
  assert!(!BUILD_SH.contains("python3"), "tools/lean/scripts/build.sh must contain zero inline Python");
  let dir = tempfile::TempDir::new().unwrap();
  let lock = dir.path().join("repo-build.lock");
  let out = Command::new("bash")
    .arg(repo_root().join("tools/lean/scripts/build.sh"))
    .args(["run", "true"])
    .env_remove("GITHUB_ACTIONS")
    .env_remove("FRAKTOR_LEAN_LOCK_HELD")
    .env_remove("FRAKTOR_LEAN_XTASK_BIN")
    .env("FRAKTOR_LEAN_LOCK_FILE", &lock)
    .output()
    .expect("run repo build.sh");
  assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
  assert!(lock.is_file(), "repo build.sh must create and acquire lock file");
}

#[test]
fn no_lean_file_or_lakefile_checks_a_heavy_queue_ticket() {
  let root = repo_root();
  let out = Command::new("git")
    .args(["ls-files", "--", "tools/lean", "tools/doc-semantic-verify/lean"])
    .current_dir(&root)
    .output()
    .expect("git ls-files");
  assert!(out.status.success());
  let mut checking = Vec::new();
  for name in String::from_utf8_lossy(&out.stdout).split_whitespace() {
    if !name.ends_with(".lean") {
      continue;
    }
    let text = fs::read_to_string(root.join(name)).unwrap();
    if text.contains("heavyQueueGuard") || text.contains("HEAVY_QUEUE_HELD") {
      checking.push(name.to_owned());
    }
  }
  assert!(checking.is_empty(), "Lean files still check heavy-queue ticket: {checking:?}");
}

#[test]
fn the_kept_heavy_queue_guard_module_has_no_code() {
  let text = fs::read_to_string(repo_root().join("tools/lean/HeavyQueueGuard.lean")).unwrap();
  let code = strip_lean_block_comments(&text);
  let lines: Vec<&str> = code.lines().map(str::trim).filter(|l| !l.is_empty()).collect();
  assert_eq!(lines, vec!["module"]);
}
