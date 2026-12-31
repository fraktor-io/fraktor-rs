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
//! logger or the default one, which is an actor and may drop the failure last (#3927), or the
//! supervisor logs nothing. The failure is one value, or an error with causes that panic as well, or
//! the failure of a Classic actor whose restarts have failed.
//!
//! A second panic while the first one unwinds would abort the process. So every case runs in a
//! child process of this binary, whose end is part of the check. Pekko leaves the failure to the
//! garbage collector, so its drop must change nothing.

use std::env;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::process::Command;

use crate::failure_log_scene::{Drops, Faults, Life, Logger, Observed, Scene, WhileWaiting};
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

fn seen(logger: Logger, site: Site, faults: Faults, fail: fn(&Scene)) -> Observed {
  let scene = Scene::new(logger);
  scene.spawn(site, faults);
  if site != Site::FirstStart {
    fail(&scene);
  }
  scene.observe()
}

/// The drop of the failure changes nothing that is seen, and the failure reaches the log or, when
/// the logger panics, its panic reaches the parent.
fn assert_that_drops_change_nothing(logger: Logger, site: Site, fail: fn(&Scene)) {
  for logger_panics in [false, true] {
    let [ordinary, brittle, nested] =
      Drops::OF_ERRORS.map(|drops| seen(logger, site, Faults { logger_panics, drops }, fail));
    assert_eq!(brittle, ordinary, "{site:?}, the logger panics: {logger_panics}");
    let values = 3 * ordinary.raised;
    let expected = Observed { raised: values, dropped: values, ..ordinary };
    assert_eq!(nested, expected, "{site:?} with causes, the logger panics: {logger_panics}");
    if Drops::at(site).contains(&Drops::EachRestartPanics) {
      let restarts = seen(logger, site, Faults { logger_panics, drops: Drops::EachRestartPanics }, Scene::fail);
      assert_eq!(restarts, expected, "{site:?} with failed restarts, the logger panics: {logger_panics}");
    }
    assert_eq!(brittle.dropped, brittle.raised, "{site:?}: every failure goes once");
    let expected = match (logger.hears(site), logger_panics) {
      | (false, _) => (0, 0),
      | (true, false) => (1, 0),
      | (true, true) => (0, 1),
    };
    assert_eq!((brittle.logged, brittle.logger_failures), expected, "{site:?}");
  }
}

fn a_brittle_failure_changes_nothing(name: &str, site: Site) {
  in_child_processes(name, |logger| assert_that_drops_change_nothing(logger, site, Scene::fail));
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
    for (logger_panics, drops, values) in [
      (false, Drops::Panics, 1),
      (true, Drops::Panics, 1),
      (false, Drops::EachCausePanics, 3),
      (true, Drops::EachCausePanics, 3),
      (false, Drops::EachRestartPanics, 3),
      (true, Drops::EachRestartPanics, 3),
    ] {
      let scene = Scene::new(logger);
      let logged = catch_unwind(AssertUnwindSafe(|| scene.log_at_the_system(Faults { logger_panics, drops })));
      assert_eq!(logged.is_err(), logger_panics, "only the panic of the logger reaches the caller");
      let seen = scene.observe();
      assert_eq!((seen.raised, seen.dropped, seen.logged), (values, values, u32::from(!logger_panics)));
    }
  });
}

/// The signal of the failed adaption holds the failure, and the supervisor gets it as well.
#[test]
fn message_adapter() {
  in_child_processes("message_adapter", |logger| {
    for site in [Site::Resumes, Site::Stops, Site::Restarts, Site::GivesUp] {
      assert_that_drops_change_nothing(logger, site, Scene::fail_to_adapt);
    }
    // The behavior handles the signal itself, so nobody else gets the failure.
    let [ordinary, brittle, nested] = Drops::OF_ERRORS
      .map(|drops| seen(logger, Site::LogsItself, Faults { logger_panics: false, drops }, Scene::fail_to_adapt));
    assert_eq!((ordinary.life, ordinary.raised, ordinary.dropped), (Life::Running, 1, 1));
    assert_eq!(brittle, ordinary);
    assert_eq!(nested, Observed { raised: 3, dropped: 3, ..ordinary });
  });
}

/// Nobody is told of the failure that stops the actor, so the kernel or the behavior lets go of it.
#[test]
fn stop_that_nobody_watches() {
  in_child_processes("stop_that_nobody_watches", |logger| {
    for spawn in [Scene::spawn_unwatched, Scene::spawn_below_the_system] {
      for (site, drops) in
        [Site::Stops, Site::GivesUp].into_iter().flat_map(|site| Drops::OF_ERRORS.map(|drops| (site, drops)))
      {
        let scene = Scene::new(logger);
        spawn(&scene, site, Faults { logger_panics: false, drops });
        scene.fail();
        let seen = scene.observe();
        assert!(seen.others_run, "{site:?}, {drops:?}");
        assert_eq!(seen.dropped, seen.raised, "{site:?}, {drops:?}: every value goes once: {seen:?}");
      }
    }
  });
}

#[test]
fn stop_at_the_first_setup() {
  in_child_processes("stop_at_the_first_setup", |logger| {
    for drops in Drops::OF_ERRORS {
      let scene = Scene::new(logger);
      scene.spawn_that_never_starts(Faults { logger_panics: false, drops });
      let seen = scene.observe();
      assert!(seen.others_run, "{drops:?}");
      assert_eq!(seen.dropped, seen.raised, "{drops:?}: every value goes once");
    }
  });
}

/// The failure of the Classic child has the values of its failed restarts side by side, and the
/// typed actor that is told of it is the last one to hold them.
#[test]
fn child_failed_of_failed_restarts() {
  in_child_processes("child_failed_of_failed_restarts", |logger| {
    let scene = Scene::new(logger);
    scene.watch_failed_restarts();
    let seen = scene.observe();
    assert_eq!((seen.raised, seen.dropped, seen.others_run), (3, 3, true), "every value goes once");
  });
}

/// The supervisor stashes the signal of a failure while it waits, and is the last one to hold it.
#[test]
fn failure_in_the_stash_of_a_supervisor() {
  in_child_processes("failure_in_the_stash_of_a_supervisor", |logger| {
    for failure in [WhileWaiting::ChildFails, WhileWaiting::MessageAdapterFails] {
      for drops in Drops::OF_ERRORS {
        let scene = Scene::new(logger);
        scene.fail_while_waiting(failure, Faults { logger_panics: false, drops });
        let seen = scene.observe();
        assert!(seen.others_run, "{failure:?}, {drops:?}");
        assert_eq!(seen.dropped, seen.raised, "{failure:?}, {drops:?}: every value goes once");
      }
    }
  });
}

/// The log of a `BehaviorTestKit` is the last one to hold the failures that a supervisor logged.
#[test]
fn failure_in_the_log_of_a_behavior_test_kit() {
  in_child_processes("failure_in_the_log_of_a_behavior_test_kit", |logger| {
    for drops in Drops::OF_ERRORS {
      let scene = Scene::new(logger);
      scene.log_to_a_behavior_test_kit(Faults { logger_panics: false, drops });
      let seen = scene.observe();
      assert_eq!((seen.dropped, seen.others_run), (seen.raised, true), "{drops:?}: every value goes once");
    }
  });
}
