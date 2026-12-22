// SPDX-License-Identifier: Apache-2.0
//! End-to-end tests of `tools/lean/scripts/build.sh` and `xtask lean-lock` (#2079, #1697, #632).

#![cfg(unix)]

use std::{
  ffi::OsStr,
  fs::{self, File},
  io::{BufRead, BufReader, ErrorKind, Read, Write},
  os::unix::{ffi::OsStrExt, fs::PermissionsExt},
  path::Path,
  process::{Command, Stdio},
  sync::mpsc,
  thread,
  time::{Duration, Instant},
};

#[path = "lean_lock/harness.rs"]
mod harness;

use harness::{
  create_fifo, dilate_with, dilated, hold_flock_exclusive, is_alive_non_zombie, read_pid, real_ps,
  run_output_with_timeout, send_signal, spawn_zombie_in_group, try_flock_exclusive, wait_until, ChildGuard, PgidGuard,
  PidGuard, ScratchLean, TouchOnDrop,
};

const BUILD_SH: &str = include_str!("../../lean/scripts/build.sh");

fn repo_root() -> std::path::PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").canonicalize().unwrap()
}

#[test]
fn dilated_clamps_subunit_factors_and_saturates_overflow() {
  let base = Duration::from_secs(10);
  assert_eq!(dilate_with(base, None), base);
  assert_eq!(dilate_with(base, Some("0.5")), base);
  assert_eq!(dilate_with(base, Some("0.0")), base);
  assert_eq!(dilate_with(base, Some("-2.0")), base);
  assert_eq!(dilate_with(base, Some("NaN")), base);
  assert_eq!(dilate_with(base, Some("inf")), base);
  assert_eq!(dilate_with(base, Some("not-a-number")), base);
  assert_eq!(dilate_with(base, Some("2.5")), Duration::from_secs(25));
  assert_eq!(dilate_with(base, Some("1e300")), Duration::MAX);
  assert_eq!(dilate_with(Duration::MAX, Some("2.0")), Duration::MAX);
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
  let _release_guard = TouchOnDrop(release.clone());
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
fn sigterm_while_waiting_for_lock_exits_immediately_without_spawning() {
  let h = ScratchLean::new();
  let _held = hold_flock_exclusive(&h.lock);
  let marker = h.root.join("should-not-run");
  let waiting = h.root.join("waiting.err");
  let err_file = File::create(&waiting).unwrap();
  let cmd = format!("touch \"{}\"", marker.display());
  let mut waiter = ChildGuard::new(
    h.xtask_lock_command(&["run", "--", "sh", "-c", &cmd], &[])
      .stdout(Stdio::null())
      .stderr(Stdio::from(err_file))
      .spawn()
      .unwrap(),
  );
  wait_until(Duration::from_secs(30), "waiter never entered lock wait", || {
    fs::read_to_string(&waiting).unwrap_or_default().contains("waiting for it to finish")
  });
  send_signal(waiter.id(), libc::SIGTERM);
  let status = waiter.wait_status(Duration::from_secs(10), "waiter remained stuck on flock after SIGTERM");
  assert_eq!(status.code(), Some(128 + libc::SIGTERM));
  assert!(!marker.exists(), "cancelled waiter must not spawn its child command");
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
  let handling = h.root.join("worker.handling");
  let release = h.root.join("worker.release");
  h.fake(
    "slow-worker",
    &format!(
      "#!/bin/sh\ntrap 'touch \"{}\"; while [ ! -e \"{}\" ]; do sleep 0.05; done; echo stopped >> \"{}\"; exit 0' TERM\n\
       touch \"{}\"\nwhile :; do sleep 0.1; done\n",
      handling.display(),
      release.display(),
      h.log.display(),
      started.display()
    ),
  );
  let mut run = h.spawn_build(&["run", "sh", "-c", "slow-worker & wait"], &[], Stdio::null());
  let _release_guard = TouchOnDrop(release.clone());
  wait_until(Duration::from_secs(30), "the worker never started", || started.exists());
  send_signal(run.id(), libc::SIGTERM);
  wait_until(Duration::from_secs(30), "the worker never entered its TERM handler", || handling.exists());
  // Probe flock directly while the worker is still finishing: the lock must remain held.
  let probe = try_flock_exclusive(&h.lock);
  assert_eq!(
    probe.err().map(|e| e.kind()),
    Some(ErrorKind::WouldBlock),
    "the run released the lock while its cancelled worker was still running"
  );
  fs::write(&release, "").unwrap();
  let _status = run.wait_status(Duration::from_secs(30), "run did not exit after worker stopped");
  assert_eq!(h.calls(), vec!["stopped"], "the run released the lock before its worker stopped");
  try_flock_exclusive(&h.lock).expect("lock must be released once every worker stops");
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
  let handling = h.root.join("worker.handling");
  let release = h.root.join("worker.release");
  h.fake(
    "slow-worker",
    &format!(
      "#!/bin/sh\ntrap 'touch \"{}\"; while [ ! -e \"{}\" ]; do sleep 0.05; done; echo stopped >> \"{}\"; exit 0' TERM\n\
       touch \"{}\"\nwhile :; do sleep 0.1; done\n",
      handling.display(),
      release.display(),
      h.log.display(),
      started.display()
    ),
  );
  let mut run = h.spawn_build(&["run", "sh", "-c", "slow-worker & wait"], &[], Stdio::null());
  let _release_guard = TouchOnDrop(release.clone());
  wait_until(Duration::from_secs(30), "the worker never started", || started.exists());
  send_signal(run.id(), libc::SIGTERM);
  wait_until(Duration::from_secs(30), "the worker never entered its TERM handler", || handling.exists());
  assert_eq!(try_flock_exclusive(&h.lock).err().map(|e| e.kind()), Some(ErrorKind::WouldBlock));
  fs::write(&release, "").unwrap();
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
fn nested_entry_works_when_home_has_trailing_slash() {
  let h = ScratchLean::new();
  let home = h.root.join("home");
  fs::create_dir_all(&home).unwrap();
  let build = h.lean.join("scripts/build.sh");
  let script = format!("bash \"{}\" holds-lock && bash \"{}\" lake build", build.display(), build.display());
  let mut cmd = h.build_command(&["run", "sh", "-c", &script], &[]);
  cmd.env_remove("FRAKTOR_LEAN_LOCK_FILE").env("HOME", format!("{}/", home.display()));
  let out = run_output_with_timeout(&mut cmd, Duration::from_secs(60), "nested build.sh with trailing slash timed out");
  assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
  assert_eq!(h.calls(), vec!["lake build"]);
}

#[test]
fn non_utf8_arguments_are_preserved_by_lean_lock() {
  let h = ScratchLean::new();
  let out_file = h.root.join("raw-arg.bin");
  let raw_bytes: &[u8] = b"arg-\xff\xfe-tail";
  let raw_arg = OsStr::from_bytes(raw_bytes);
  let mut cmd = h.xtask_lock_command(&["run", "--", "sh", "-c", "printf '%s' \"$1\" > \"$2\"", "_"], &[]);
  cmd.arg(raw_arg).arg(&out_file);
  let out = run_output_with_timeout(&mut cmd, Duration::from_secs(60), "xtask lean-lock with non-UTF-8 arg timed out");
  assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
  assert_eq!(fs::read(&out_file).unwrap(), raw_bytes);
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
  let out = run_output_with_timeout(&mut cmd, Duration::from_secs(60), "default lock build.sh timed out");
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
  let mut no_lock = h.xtask_lock_command(&["holds-lock"], &[]);
  assert_eq!(
    run_output_with_timeout(&mut no_lock, Duration::from_secs(60), "holds-lock timed out").status.code(),
    Some(1)
  );
  let mut gha = h.xtask_lock_command(&["holds-lock"], &[("GITHUB_ACTIONS", "true")]);
  assert_eq!(
    run_output_with_timeout(&mut gha, Duration::from_secs(60), "holds-lock GHA timed out").status.code(),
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
  // Synchronized at the earliest observable boundary (descendant PID written): every iteration
  // must observe a live descendant and prove SIGTERM reaches it with zero orphans.
  let mut observed_descendants = 0usize;
  for iter in 0..8usize {
    let pid_file = h.root.join(format!("sync-startup-{iter}.pid"));
    let cmd = format!("sleep 300 >/dev/null 2>&1 & echo $! > \"{}\"; wait", pid_file.display());
    let mut run = ChildGuard::new(
      h.xtask_lock_command(&["run", "--", "sh", "-c", &cmd], &[])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap(),
    );
    wait_until(Duration::from_secs(30), "descendant PID was never written", || read_pid(&pid_file).is_some());
    let inner = read_pid(&pid_file).unwrap();
    let _guard = PidGuard(inner);
    observed_descendants += 1;
    send_signal(run.id(), libc::SIGTERM);
    let _status = run.wait_status(Duration::from_secs(30), "synchronized startup run did not exit");
    wait_until(Duration::from_secs(10), "startup SIGTERM left an orphaned descendant", || !is_alive_non_zombie(inner));
    try_flock_exclusive(&h.lock).expect("lock must be released after startup SIGTERM");
  }
  assert_eq!(observed_descendants, 8);

  // Immediate pre-readiness SIGTERM burst (zero sleep): whether SIGTERM lands before or during
  // child spawn, no descendant may survive and the lock must be released.
  for iter in 0..4usize {
    let pid_file = h.root.join(format!("immediate-startup-{iter}.pid"));
    let cmd = format!("sleep 300 >/dev/null 2>&1 & echo $! > \"{}\"; wait", pid_file.display());
    let mut run = ChildGuard::new(
      h.xtask_lock_command(&["run", "--", "sh", "-c", &cmd], &[])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap(),
    );
    send_signal(run.id(), libc::SIGTERM);
    let _status = run.wait_status(Duration::from_secs(30), "immediate startup run did not exit");
    if let Some(inner) = read_pid(&pid_file) {
      let _guard = PidGuard(inner);
      wait_until(Duration::from_secs(10), "immediate SIGTERM left an orphaned descendant", || {
        !is_alive_non_zombie(inner)
      });
    }
    try_flock_exclusive(&h.lock).expect("lock must be released after immediate SIGTERM");
  }
}

#[test]
fn cancellation_polling_uses_bounded_exponential_backoff() {
  let h = ScratchLean::new();
  let started = h.root.join("worker.started");
  let release = h.root.join("worker.release");
  let req_fifo_path = h.root.join("ps-req.fifo");
  let ack_fifo_path = h.root.join("ps-ack.fifo");
  let mut req_keepalive = create_fifo(&req_fifo_path);
  let req_reader = req_keepalive.try_clone().unwrap();
  let ack_keepalive = create_fifo(&ack_fifo_path);
  let mut ack_writer = ack_keepalive.try_clone().unwrap();

  let (tx, rx) = mpsc::channel::<Instant>();
  let reader_handle = thread::spawn(move || {
    let mut lines = BufReader::new(req_reader).lines();
    while let Some(Ok(line)) = lines.next() {
      if line == "done" {
        break;
      }
      // Record timestamp before releasing the producer via ack_fifo so polls cannot buffer
      // together.
      let now = Instant::now();
      let _ack = writeln!(ack_writer, "ok");
      let _sent = tx.send(now);
    }
  });

  h.fake(
    "ps",
    &format!(
      "#!/bin/sh\necho tick > \"{}\"\nIFS= read -r _ack < \"{}\"\nexec {} \"$@\"\n",
      req_fifo_path.display(),
      ack_fifo_path.display(),
      real_ps()
    ),
  );
  h.fake(
    "slow-worker",
    &format!(
      "#!/bin/sh\ntrap 'while [ ! -e \"{}\" ]; do sleep 0.05; done; echo stopped >> \"{}\"; exit 0' TERM\n\
       touch \"{}\"\nwhile :; do sleep 0.1; done\n",
      release.display(),
      h.log.display(),
      started.display()
    ),
  );
  let mut run = h.spawn_build(&["run", "sh", "-c", "slow-worker & wait"], &[], Stdio::null());
  let _release_guard = TouchOnDrop(release.clone());
  wait_until(Duration::from_secs(30), "the worker never started", || started.exists());
  send_signal(run.id(), libc::SIGTERM);

  let mut timestamps = Vec::with_capacity(8);
  let deadline = Instant::now() + dilated(Duration::from_secs(30));
  while timestamps.len() < 8 {
    let remaining = deadline.saturating_duration_since(Instant::now());
    let tick = rx.recv_timeout(remaining).expect("timed out waiting for 8 backoff polls");
    timestamps.push(tick);
  }
  fs::write(&release, "").unwrap();
  let _status = run.wait_status(Duration::from_secs(30), "run did not exit after worker release");
  assert_eq!(h.calls(), vec!["stopped"]);

  drop(rx);
  let _wake = writeln!(req_keepalive, "done");
  drop(req_keepalive);
  drop(ack_keepalive);
  let _done = reader_handle.join();

  let gaps: Vec<Duration> = timestamps.windows(2).map(|w| w[1].saturating_duration_since(w[0])).collect();
  let early_min = gaps[0].min(gaps[1]);
  let late_max = gaps[5].max(gaps[6]);
  // Early polls start at 10ms->20ms (rejects fixed 250ms polling).
  assert!(
    early_min < Duration::from_millis(150),
    "expected fast initial backoff (<150ms), got early_min={early_min:?}, gaps={gaps:?}"
  );
  // Later polls reach the 250ms cap (rejects fixed 50ms/100ms polling and tolerates CPU
  // contention).
  assert!(
    late_max >= Duration::from_millis(180),
    "expected backed-off interval (>=180ms), got late_max={late_max:?}, gaps={gaps:?}"
  );
  assert!(
    late_max >= early_min.saturating_mul(2),
    "expected backoff interval growth (late_max >= 2 * early_min), got gaps={gaps:?}"
  );
}

#[test]
fn build_sh_has_no_inline_python_and_builds_host_xtask_despite_cross_target() {
  assert!(!BUILD_SH.contains("python3"), "tools/lean/scripts/build.sh must contain zero inline Python");
  let dir = tempfile::TempDir::new().unwrap();
  let lock = dir.path().join("repo-build.lock");
  let mut cmd = Command::new("bash");
  cmd
    .arg(repo_root().join("tools/lean/scripts/build.sh"))
    .args(["run", "true"])
    .env_remove("GITHUB_ACTIONS")
    .env_remove("FRAKTOR_LEAN_LOCK_HELD")
    .env_remove("FRAKTOR_LEAN_XTASK_BIN")
    .env("CARGO_BUILD_TARGET", "thumbv7em-none-eabihf")
    .env("FRAKTOR_LEAN_LOCK_FILE", &lock);
  let out = run_output_with_timeout(&mut cmd, Duration::from_secs(120), "repo build.sh timed out");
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
fn no_tracked_lean_file_mentions_heavy_queue_guard() {
  let root = repo_root();
  assert!(
    !root.join("tools/lean/HeavyQueueGuard.lean").exists(),
    "tools/lean/HeavyQueueGuard.lean must stay deleted (#633)"
  );
  let out = Command::new("git").args(["ls-files", "--", "*.lean"]).current_dir(&root).output().expect("git ls-files");
  assert!(out.status.success());
  let mut mentioning = Vec::new();
  for name in String::from_utf8_lossy(&out.stdout).lines() {
    if name.is_empty() {
      continue;
    }
    let text = fs::read_to_string(root.join(name)).unwrap();
    if text.contains("HeavyQueueGuard") {
      mentioning.push(name.to_owned());
    }
  }
  assert!(mentioning.is_empty(), "Tracked Lean files still mention HeavyQueueGuard: {mentioning:?}");
}
