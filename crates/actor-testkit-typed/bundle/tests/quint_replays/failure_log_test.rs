// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A failure whose value panics as it is dropped, at every place where the typed kernel logs one,
//! with a logger that works and with one that panics (#3944). The system has the standard output
//! logger or the default one, which is an actor and may drop the failure last (#3927).
//!
//! A second panic while the first one unwinds would abort the process. So every case runs in a
//! child process of this binary, whose end is part of the check. Pekko leaves the failure to the
//! garbage collector, so its drop must change nothing.

use std::env;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::process::Command;

use crate::failure_log_scene::{Faults, Logger, Observed, Scene};
use crate::typed_failure_log_drop_mbt_test::Site;

const IN_CHILD: &str = "FRAKTOR_FAILURE_LOG_CHILD";

/// Runs `body` with each logger in a child process of this binary, which must come to its end by
/// itself.
fn in_child_processes(name: &str, body: impl FnOnce(Logger)) {
  if let Some(wanted) = env::var_os(IN_CHILD) {
    let logger = Logger::ALL.into_iter().find(|logger| wanted == *format!("{logger:?}"));
    return body(logger.expect("the parent names a logger"));
  }
  for logger in Logger::ALL {
    let output = Command::new(env::current_exe().expect("the path of this test binary"))
      .args(["--exact", &format!("failure_log_test::{name}"), "--nocapture"])
      .env(IN_CHILD, format!("{logger:?}"))
      .output()
      .expect("the test binary runs again");
    let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
    assert!(output.status.success(), "{name}, {logger:?} ended with {}:\n{stdout}\n{stderr}", output.status);
    assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
  }
}

fn seen(logger: Logger, site: Site, faults: Faults) -> Observed {
  let scene = Scene::new(logger);
  scene.spawn(site, faults);
  if site != Site::FirstStart {
    scene.fail();
  }
  scene.observe()
}

/// The drop of the failure changes nothing that is seen, and the failure reaches the log or, when
/// the logger panics, its panic reaches the parent.
fn a_brittle_failure_changes_nothing(name: &str, site: Site) {
  in_child_processes(name, |logger| {
    for logger_panics in [false, true] {
      let [ordinary, brittle] =
        [false, true].map(|drop_panics| seen(logger, site, Faults { logger_panics, drop_panics }));
      assert_eq!(brittle, ordinary, "{site:?}, the logger panics: {logger_panics}");
      assert_eq!(brittle.dropped, brittle.raised, "{site:?}: every failure goes once");
      assert_eq!((brittle.logged, brittle.logger_failures), if logger_panics { (0, 1) } else { (1, 0) }, "{site:?}");
    }
  });
}

#[test]
fn resume_supervisor() {
  a_brittle_failure_changes_nothing("resume_supervisor", Site::Resumes);
}

#[test]
fn stop_supervisor() {
  a_brittle_failure_changes_nothing("stop_supervisor", Site::Stops);
}

#[test]
fn restart_after_a_message() {
  a_brittle_failure_changes_nothing("restart_after_a_message", Site::Restarts);
}

#[test]
fn backoff_that_may_restart_no_more() {
  a_brittle_failure_changes_nothing("backoff_that_may_restart_no_more", Site::GivesUp);
}

#[test]
fn restart_after_the_first_setup() {
  a_brittle_failure_changes_nothing("restart_after_the_first_setup", Site::FirstStart);
}

#[test]
fn restart_after_a_later_setup() {
  a_brittle_failure_changes_nothing("restart_after_a_later_setup", Site::LaterStart);
}

#[test]
fn pre_restart_of_a_running_behavior() {
  a_brittle_failure_changes_nothing("pre_restart_of_a_running_behavior", Site::PreRestart);
}

#[test]
fn pre_restart_of_a_failed_setup() {
  a_brittle_failure_changes_nothing("pre_restart_of_a_failed_setup", Site::PreRestartOfStart);
}

#[test]
fn logger_of_an_actor() {
  a_brittle_failure_changes_nothing("logger_of_an_actor", Site::LogsItself);
}

#[test]
fn logger_of_the_system() {
  in_child_processes("logger_of_the_system", |logger| {
    for logger_panics in [false, true] {
      let scene = Scene::new(logger);
      let logged = catch_unwind(AssertUnwindSafe(|| {
        scene.log_at_the_system(Faults { logger_panics, drop_panics: true });
      }));
      assert_eq!(logged.is_err(), logger_panics, "only the panic of the logger reaches the caller");
      let seen = scene.observe();
      assert_eq!((seen.raised, seen.dropped, seen.logged), (1, 1, u32::from(!logger_panics)));
    }
  });
}
