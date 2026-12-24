// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use std::{
  env,
  fs::{self, OpenOptions},
  io::{self, Write},
  num::NonZeroUsize,
  path::PathBuf,
  process::{self, Command},
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc, Mutex, OnceLock,
  },
  thread,
  time::{Duration, Instant},
};
#[cfg(unix)]
use std::{
  io::{BufRead, BufReader},
  os::unix::process::ExitStatusExt,
  process::Stdio,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{coordinated_shutdown::CoordinatedShutdownId, ActorSystem},
    setup::ActorSystemSetup,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_port::shutdown_hook::ShutdownHookError;
use fraktor_testkit::test_kit_extension::{TestKitSettings, TestTimeFactor};

const CHILD_MODE_ENV: &str = "FRAKTOR_SHUTDOWN_HOOK_CHILD_MODE";
const MARKER_PATH_ENV: &str = "FRAKTOR_SHUTDOWN_HOOK_MARKER_PATH";

fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

#[test]
fn channel_boundary_exposes_shutdown_hooks_and_registers_cancellable_hook() {
  let boundary = Arc::new(ChannelBoundary::new());
  assert!(boundary.shutdown_hooks().is_some(), "ChannelBoundary must supply OS shutdown hooks");

  let mut system = ActorSystem::new("std-shutdown-hooks-register", boundary);
  let cs = system.register_extension(&CoordinatedShutdownId).expect("CoordinatedShutdown extension");

  let ran = Arc::new(AtomicUsize::new(0));
  let ran_clone = Arc::clone(&ran);
  let handle = cs.add_cancellable_jvm_shutdown_hook(move || {
    ran_clone.fetch_add(1, Ordering::AcqRel);
  });
  assert!(!handle.is_cancelled(), "hook registered on ChannelBoundary must not be already cancelled");
  assert!(handle.cancel(), "cancelling a live shutdown hook must return true");
  assert!(handle.is_cancelled(), "cancelled hook handle must report is_cancelled");
  assert!(!handle.cancel(), "cancelling an already-cancelled hook must return false");
  assert_eq!(ran.load(Ordering::Acquire), 0);

  system.terminate();
  system.run_until_idle();
  assert!(system.when_terminated().is_completed());
}

#[cfg(unix)]
#[test]
fn sigterm_runs_coordinated_shutdown_and_user_hook_but_skips_cancelled_hook() {
  let unique = format!("fraktor-sigterm-hook-{}-{}.log", process::id(), Instant::now().elapsed().as_nanos());
  let marker_path = env::temp_dir().join(unique);
  let _ = fs::remove_file(&marker_path);

  let exe = env::current_exe().expect("current test executable path");
  let mut child = Command::new(exe)
    .arg("--exact")
    .arg("std_shutdown_hooks_test::std_shutdown_hooks_child_helper")
    .arg("--nocapture")
    .env(CHILD_MODE_ENV, "sigterm")
    .env(MARKER_PATH_ENV, &marker_path)
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .expect("spawn child test process");

  let stdout = child.stdout.take().expect("child stdout");
  let (ready_tx, ready_rx) = mpsc::channel();
  let reader_handle = thread::spawn(move || {
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    while reader.read_line(&mut line).unwrap_or(0) > 0 {
      if line.trim() == "READY" {
        let _ = ready_tx.send(());
        break;
      }
      line.clear();
    }
  });

  ready_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("child process did not signal READY in time");
  let _ = reader_handle.join();

  let kill_status =
    Command::new("kill").arg("-TERM").arg(child.id().to_string()).status().expect("send SIGTERM to child");
  assert!(kill_status.success(), "kill -TERM failed with {kill_status}");

  let deadline = Instant::now() + dilated(Duration::from_secs(10));
  let exit_status = loop {
    if let Some(status) = child.try_wait().expect("poll child status") {
      break status;
    }
    assert!(Instant::now() < deadline, "child process did not exit after SIGTERM within timeout");
    thread::sleep(dilated(Duration::from_millis(10)));
  };

  assert_eq!(exit_status.signal(), Some(15), "child must terminate via SIGTERM (15), got {exit_status:?}");

  let contents = fs::read_to_string(&marker_path).unwrap_or_default();
  let _ = fs::remove_file(&marker_path);

  assert!(
    contents.lines().any(|line| line == "coordinated_task"),
    "expected coordinated_task in marker file, got:\n{contents}"
  );
  assert!(contents.lines().any(|line| line == "user_hook"), "expected user_hook in marker file, got:\n{contents}");
  assert!(!contents.lines().any(|line| line == "cancelled_hook"), "cancelled_hook must not run, got:\n{contents}");
}

#[test]
fn atexit_runs_registered_hooks_and_rejects_late_registration() {
  let unique = format!("fraktor-atexit-hook-{}-{}.log", process::id(), Instant::now().elapsed().as_nanos());
  let marker_path = env::temp_dir().join(unique);
  let _ = fs::remove_file(&marker_path);

  let exe = env::current_exe().expect("current test executable path");
  let output = Command::new(exe)
    .arg("--exact")
    .arg("std_shutdown_hooks_test::std_shutdown_hooks_child_helper")
    .arg("--nocapture")
    .env(CHILD_MODE_ENV, "atexit")
    .env(MARKER_PATH_ENV, &marker_path)
    .output()
    .expect("run atexit child test process");

  assert!(
    output.status.success(),
    "atexit child process failed: status={:?}, stderr={}",
    output.status,
    String::from_utf8_lossy(&output.stderr)
  );

  let contents = fs::read_to_string(&marker_path).unwrap_or_default();
  let _ = fs::remove_file(&marker_path);

  assert!(contents.lines().any(|line| line == "atexit_hook"), "expected atexit_hook in marker file, got:\n{contents}");
  assert!(
    contents.lines().any(|line| line == "late_add_rejected"),
    "expected late_add_rejected in marker file, got:\n{contents}"
  );
}

#[test]
fn returning_from_main_runs_coordinated_shutdown_task_for_static_system() {
  let unique = format!("fraktor-return-main-hook-{}-{}.log", process::id(), Instant::now().elapsed().as_nanos());
  let marker_path = env::temp_dir().join(unique);
  let _ = fs::remove_file(&marker_path);

  let exe = env::current_exe().expect("current test executable path");
  let output = Command::new(exe)
    .arg("--exact")
    .arg("std_shutdown_hooks_test::std_shutdown_hooks_child_helper")
    .arg("--test-threads=1")
    .arg("--nocapture")
    .env(CHILD_MODE_ENV, "return_from_main")
    .env(MARKER_PATH_ENV, &marker_path)
    .output()
    .expect("run return_from_main child test process");

  assert!(
    output.status.success(),
    "return_from_main child process failed: status={:?}, stderr={}",
    output.status,
    String::from_utf8_lossy(&output.stderr)
  );

  let contents = fs::read_to_string(&marker_path).unwrap_or_default();
  let _ = fs::remove_file(&marker_path);

  assert!(
    contents.lines().any(|line| line == "coordinated_task"),
    "expected coordinated_task in marker file, got:\n{contents}"
  );
}

#[test]
fn process_exit_runs_coordinated_shutdown_task_and_preserves_exit_code() {
  let unique = format!("fraktor-process-exit-hook-{}-{}.log", process::id(), Instant::now().elapsed().as_nanos());
  let marker_path = env::temp_dir().join(unique);
  let _ = fs::remove_file(&marker_path);

  let exe = env::current_exe().expect("current test executable path");
  let output = Command::new(exe)
    .arg("--exact")
    .arg("std_shutdown_hooks_test::std_shutdown_hooks_child_helper")
    .arg("--test-threads=1")
    .arg("--nocapture")
    .env(CHILD_MODE_ENV, "process_exit")
    .env(MARKER_PATH_ENV, &marker_path)
    .output()
    .expect("run process_exit child test process");

  assert_eq!(
    output.status.code(),
    Some(3),
    "process_exit child must exit with code 3, got status={:?}, stderr={}",
    output.status,
    String::from_utf8_lossy(&output.stderr)
  );

  let contents = fs::read_to_string(&marker_path).unwrap_or_default();
  let _ = fs::remove_file(&marker_path);

  assert!(
    contents.lines().any(|line| line == "coordinated_task"),
    "expected coordinated_task in marker file, got:\n{contents}"
  );
}

#[test]
fn std_shutdown_hooks_child_helper() {
  let Ok(mode) = env::var(CHILD_MODE_ENV) else {
    return;
  };
  let marker_path = PathBuf::from(env::var(MARKER_PATH_ENV).expect("marker path env"));
  match mode.as_str() {
    | "sigterm" => run_sigterm_child(marker_path),
    | "atexit" => run_atexit_child(marker_path),
    | "return_from_main" => run_static_system_child(marker_path, false),
    | "process_exit" => run_static_system_child(marker_path, true),
    | _ => {},
  }
}

static STATIC_CHILD_SYSTEM: OnceLock<Mutex<Option<ActorSystem>>> = OnceLock::new();

fn run_static_system_child(marker_path: PathBuf, call_process_exit: bool) {
  let threads = NonZeroUsize::new(2).expect("two threads");
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(ForkJoinExecutorFactory::new(threads)), Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(ForkJoinExecutorFactory::new(threads)), Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let boundary = Arc::new(ChannelBoundary::new());
  let mut system = ActorSystem::with_setup("static-exit-child-system", boundary, setup);
  let cs = system.register_extension(&CoordinatedShutdownId).expect("CoordinatedShutdown extension");

  cs.add_task("before-service-unbind", "write-marker", move || {
    let marker = marker_path.clone();
    async move {
      append_marker(&marker, "coordinated_task");
      Ok(())
    }
  })
  .expect("register coordinated shutdown task");

  let slot = STATIC_CHILD_SYSTEM.get_or_init(|| Mutex::new(None));
  *slot.lock().expect("lock static system slot") = Some(system);

  if call_process_exit {
    process::exit(3);
  }
}

fn run_atexit_child(marker_path: PathBuf) {
  let boundary = Arc::new(ChannelBoundary::new());
  let hooks = boundary.shutdown_hooks().expect("ChannelBoundary supplies shutdown hooks");
  let hooks_inside = Arc::clone(&hooks);
  let id = hooks
    .add_hook(
      "atexit-marker",
      Box::new(move || {
        append_marker(&marker_path, "atexit_hook");
        if matches!(hooks_inside.add_hook("late", Box::new(|| {})), Err(ShutdownHookError::ShutdownInProgress)) {
          append_marker(&marker_path, "late_add_rejected");
        }
      }),
    )
    .expect("register atexit hook");
  assert!(id.as_u64() > 0);
}

fn run_sigterm_child(marker_path: PathBuf) {
  let boundary = Arc::new(ChannelBoundary::new());
  let mut system = ActorSystem::new("sigterm-child-system", boundary);
  let settings = TestKitSettings::from_system(&system);
  let cs = system.register_extension(&CoordinatedShutdownId).expect("CoordinatedShutdown extension");

  let task_marker = marker_path.clone();
  let task_sleep = settings.dilated(Duration::from_millis(30));
  let task_recv_timeout = settings.dilated(Duration::from_secs(5));
  cs.add_task("before-service-unbind", "write-marker", move || {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
      thread::sleep(task_sleep);
      append_marker(&task_marker, "coordinated_task");
      let _ = tx.send(());
    });
    async move {
      let _ = rx.recv_timeout(task_recv_timeout);
      Ok(())
    }
  })
  .expect("register coordinated shutdown task");

  let user_marker = marker_path.clone();
  let user_handle = cs.add_cancellable_jvm_shutdown_hook(move || {
    append_marker(&user_marker, "user_hook");
  });
  assert!(!user_handle.is_cancelled());

  let cancelled_marker = marker_path;
  let cancelled_handle = cs.add_cancellable_jvm_shutdown_hook(move || {
    append_marker(&cancelled_marker, "cancelled_hook");
  });
  assert!(cancelled_handle.cancel());

  let mut stdout = io::stdout().lock();
  writeln!(stdout, "READY").expect("write READY");
  stdout.flush().expect("flush READY");
  drop(stdout);

  // Stay alive after the system terminates: the signal watcher re-raises SIGTERM only once every
  // hook has finished, and a normal exit before that would hide the signal from the parent.
  let wait_limit = Instant::now() + dilated(Duration::from_secs(15));
  while Instant::now() < wait_limit {
    if !system.when_terminated().is_completed() {
      system.run_until_idle();
    }
    thread::sleep(dilated(Duration::from_millis(5)));
  }
}

fn append_marker(path: &PathBuf, line: &str) {
  let mut file = OpenOptions::new().create(true).append(true).open(path).expect("open marker file");
  writeln!(file, "{line}").expect("write marker line");
  file.flush().expect("flush marker file");
}
