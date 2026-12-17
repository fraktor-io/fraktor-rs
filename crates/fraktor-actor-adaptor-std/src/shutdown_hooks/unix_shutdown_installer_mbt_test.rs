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

//! Unix installer traces from unix_shutdown_installer.qnt (#593).
//!
//! The watcher observation is publication of the pipe write FD. It stays
//! published after hand-back. Only the model injects atexit and individual
//! sigaction failures. The child exhausts descriptors to fail pipe creation.

use alloc::{format, string::String, vec::Vec};
use core::{ffi::c_int, mem::MaybeUninit, ptr, sync::atomic::Ordering};
use std::{
  collections::BTreeMap,
  env,
  io::{self, Write},
};

use fraktor_actor_port::shutdown_hook::{ShutdownHookError, ShutdownHooks};
use serde::Deserialize;

use super::{
  super::{signal_handler, INSTALL_STATE, SIGNAL_WRITE_FD},
  add_with_exhausted_descriptors, application_sigint, count_sigterm, counting_hook, install_counting_sigterm_handler,
  raise_sigterm_and_wait, run_child_test, set_disposition, set_sigterm_blocked, EXECUTED,
};
use crate::shutdown_hooks::StdShutdownHooks;

const RUN: &str = "FRAKTOR_UNIX_INSTALLER_RUN";
const CHILD: &str = "shutdown_hooks::unix_signal_handler::tests::unix_shutdown_installer_mbt_test::installer_child";

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Disposition {
  Application,
  Ignored,
  Pipe,
}

#[derive(Deserialize)]
struct Signal {
  current: Disposition,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Installer {
  watcher: bool,
  term: Signal,
  intr: Signal,
  handed_back: bool,
}

#[derive(Debug, PartialEq, Eq)]
struct Observed {
  write_fd_registered: bool,
  term: Disposition,
  intr: Disposition,
  handed_back: bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  s: Installer,
}

fn disposition(sig: c_int, application: libc::sighandler_t) -> Disposition {
  let mut current = MaybeUninit::<libc::sigaction>::uninit();
  // SAFETY: a null new action only queries the disposition into writable storage.
  assert_eq!(unsafe { libc::sigaction(sig, ptr::null(), current.as_mut_ptr()) }, 0);
  // SAFETY: the query succeeded.
  let handler = unsafe { current.assume_init() }.sa_sigaction;
  if handler == application {
    Disposition::Application
  } else if handler == libc::SIG_IGN {
    Disposition::Ignored
  } else {
    assert_eq!(handler, signal_handler as *const () as libc::sighandler_t);
    Disposition::Pipe
  }
}

fn observed() -> Observed {
  Observed {
    write_fd_registered: SIGNAL_WRITE_FD.load(Ordering::Acquire) >= 0,
    term: disposition(libc::SIGTERM, count_sigterm as *const () as libc::sighandler_t),
    intr: disposition(libc::SIGINT, application_sigint as *const () as libc::sighandler_t),
    handed_back: INSTALL_STATE.lock().expect("installer lock").handed_back,
  }
}

fn trace(run: &str) -> Vec<Row> {
  let mut traces: BTreeMap<String, Vec<Row>> =
    serde_json::from_str(include_str!("../../tests/unix_shutdown_installer_traces.json")).expect("installer traces");
  traces.remove(run).expect("named installer run")
}

fn step(action: &str, hooks: &mut usize) {
  match action {
    | init if init.starts_with("initWith(") => {
      install_counting_sigterm_handler();
      set_disposition(libc::SIGINT, libc::SIG_IGN);
    },
    | "failPipe" => {
      add_with_exhausted_descriptors();
      *hooks += 1;
    },
    | "add" => {
      let late = INSTALL_STATE.lock().expect("installer lock").handed_back;
      // A newly spawned watcher inherits the blocked mask and must unblock SIGTERM on hand-back.
      set_sigterm_blocked(libc::SIG_BLOCK);
      let result = StdShutdownHooks.add_hook("installer", counting_hook());
      set_sigterm_blocked(libc::SIG_UNBLOCK);
      if late {
        assert!(matches!(result, Err(ShutdownHookError::ShutdownInProgress)));
      } else {
        result.expect("register hook");
        *hooks += 1;
      }
    },
    | "applicationInstallsInt" => set_disposition(libc::SIGINT, application_sigint as *const () as libc::sighandler_t),
    | "handBack" => {
      raise_sigterm_and_wait();
      assert_eq!(EXECUTED.load(Ordering::Acquire), *hooks);
    },
    | other => panic!("unknown installer action {other}"),
  }
}

#[test]
fn installer_child() {
  let Ok(run) = env::var(RUN) else {
    return;
  };
  let mut hooks = 0;
  let rows = trace(&run);
  for (index, row) in rows.iter().enumerate() {
    step(&row.action, &mut hooks);
    let model = Observed {
      write_fd_registered: row.s.watcher,
      term: row.s.term.current,
      intr: row.s.intr.current,
      handed_back: row.s.handed_back,
    };
    let real = observed();
    if real != model {
      writeln!(io::stdout().lock(), "\nMBT {index} {} {model:?} {real:?}", row.action).expect("report divergence");
      return;
    }
  }
  writeln!(io::stdout().lock(), "\nMBT complete {}", rows.len()).expect("report completion");
}

fn replay(run: &str) -> String {
  let rows = trace(run);
  let output = run_child_test(CHILD, RUN, run);
  let stdout = String::from_utf8(output.stdout).expect("child stdout");
  let line =
    stdout.lines().find_map(|line| line.find("MBT ").map(|offset| &line[offset..])).expect("child reported a result");
  if line.starts_with("MBT complete") {
    assert_eq!(line, format!("MBT complete {}", rows.len()));
  }
  line.into()
}

#[test]
fn installer_replays_positive_runs() {
  for (run, count) in [("retryAndHandBackTest", 6), ("replaceBothTest", 4)] {
    assert_eq!(replay(run), format!("MBT complete {count}"), "{run}");
  }
}

#[test]
fn installer_rejects_negative_controls() {
  use Disposition::{Application, Ignored, Pipe};

  let pending = Observed { write_fd_registered: false, term: Application, intr: Ignored, handed_back: false };
  let ready = Observed { write_fd_registered: true, term: Pipe, intr: Ignored, handed_back: false };
  let restored = Observed { write_fd_registered: true, term: Application, intr: Ignored, handed_back: true };
  let preserved = Observed { intr: Application, ..restored };
  let reinstalled = Observed { term: Pipe, ..restored };
  for (run, index, action, model, real) in [
    ("noRetryTest", 2, "add", &pending, &ready),
    ("restoreUntouchedTest", 3, "handBack", &restored, &preserved),
    ("noGuardTest", 3, "add", &reinstalled, &restored),
  ] {
    assert_eq!(replay(run), format!("MBT {index} {action} {model:?} {real:?}"), "{run}");
  }
}
