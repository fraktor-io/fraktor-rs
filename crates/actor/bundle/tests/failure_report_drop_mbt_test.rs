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

//! Failures whose `Drop` panics, reported to a log handler that panics as well (#3960).
//!
//! Two panics at once end the process, so every regression test runs in a child process.
//!
//! Also replays `../kernel/specs/boundary/failure_report_drop_boundary.qnt` against real systems.

mod support {
  mod failure_reports;
  mod replay_trail;
  mod spawner_boundary;
  pub(super) use failure_reports::{report, Handler, Raised, Reporter, Shown};
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  use spawner_boundary::SpawnerBoundary;
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::env;
use std::fs::{self, File};
use std::io;
use std::process::{self, Command};
use std::rc::Rc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor_kernel::kernel::actor::scheduler::{InlineTaskExecutor, TaskExecutor};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::de::DeserializeOwned;
use serde::Deserialize;

use support::{differences_after, report, Compared, Differences, Fields, Handler, Raised, Reporter, Shown, Trail};

const SPEC: &str = "../kernel/specs/boundary/failure_report_drop_boundary.qnt";
const MAIN: &str = "failure_report_drop_boundary";
const SEED: &str = "0x3960";
const WALKS: (usize, usize) = (500, 3);
const MUTANT_WALKS: (usize, usize) = (60, 2);
const IN_CHILD: &str = "FRAKTOR_FAILURE_REPORT_DROP_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: impl FnOnce()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = env::temp_dir().join(format!("failure-report-drop-{}-{name}.txt", process::id()));
  let sink = File::create(&output).expect("a file for the output of the child");
  let mut child = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .stdout(sink.try_clone().expect("a second handle of the file"))
    .stderr(sink)
    .spawn()
    .expect("the test binary runs again");
  let deadline = Instant::now() + dilated(Duration::from_secs(20));
  let status = loop {
    if let Some(status) = child.try_wait().expect("the state of the child") {
      break Some(status);
    }
    if Instant::now() >= deadline {
      child.kill().expect("the child ends");
      child.wait().expect("the child is gone");
      break None;
    }
    thread::sleep(dilated(Duration::from_millis(5)));
  };
  let text = fs::read(&output).expect("the output of the child");
  fs::remove_file(&output).expect("the file goes");
  let text = String::from_utf8_lossy(&text);
  let status = status.unwrap_or_else(|| panic!("{name} hangs:\n{text}"));
  assert!(status.success(), "{name} ended with {status}:\n{text}");
  assert!(text.contains("1 passed"), "the child ran no test:\n{text}");
}

fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

/// Lets `reporter` report to a log where each of the handlers panics, and checks what the log and
/// the caller have got. A drop that panics changes nothing about it.
fn assert_reports(name: &str, reporter: Reporter, expected: &[(Handler, Shown)]) {
  in_a_child_process(name, || {
    // The quiet log comes last: its cases fail without ending the process.
    for (handler, expected) in expected.iter().rev() {
      for drop_panics in [false, true] {
        let shown = report(reporter, *handler, drop_panics);
        assert_eq!(shown, *expected, "{reporter:?}, {handler:?}, the drop panics: {drop_panics}");
      }
    }
  });
}

const fn shown(received: usize, sunk: usize, raised: Raised) -> Shown {
  Shown { received, sunk, dropped: 1, gone_early: false, raised }
}

/// The event goes to the event stream and then to the sink, and the first panic goes on.
const STREAM_AND_SINK: [(Handler, Shown); 3] = [
  (Handler::Quiet, shown(1, 1, Raised::NoPanic)),
  (Handler::Subscriber, shown(1, 0, Raised::ByHandler)),
  (Handler::Sink, shown(1, 1, Raised::ByHandler)),
];

/// A publisher asks its filter, and then hands the event to the event stream.
const FILTER_AND_STREAM: [(Handler, Shown); 3] = [
  (Handler::Quiet, shown(1, 0, Raised::NoPanic)),
  (Handler::Filter, shown(0, 0, Raised::ByHandler)),
  (Handler::Subscriber, shown(1, 0, Raised::ByHandler)),
];

#[test]
fn a_task_of_the_dispatcher() {
  assert_reports("a_task_of_the_dispatcher", Reporter::DispatcherTask, &STREAM_AND_SINK);
}

#[test]
fn a_failure_given_to_the_dispatcher() {
  assert_reports("a_failure_given_to_the_dispatcher", Reporter::DispatcherFailure, &STREAM_AND_SINK);
}

#[test]
fn a_task_failure_given_to_the_dispatcher() {
  assert_reports("a_task_failure_given_to_the_dispatcher", Reporter::DispatcherTaskFailure, &STREAM_AND_SINK);
}

#[test]
fn a_failure_given_to_the_task_executor() {
  assert_reports("a_failure_given_to_the_task_executor", Reporter::ExecutorFailure, &STREAM_AND_SINK);
}

#[test]
fn a_task_failure_given_to_the_task_executor() {
  assert_reports("a_task_failure_given_to_the_task_executor", Reporter::ExecutorTaskFailure, &STREAM_AND_SINK);
}

#[test]
fn a_task_of_the_system_scheduler() {
  assert_reports("a_task_of_the_system_scheduler", Reporter::SystemScheduler, &STREAM_AND_SINK);
}

/// The panic of a handler leaves the scheduler, which drops the tasks that still wait.
#[test]
fn a_scheduler_with_another_task() {
  let expected = [
    (Handler::Subscriber, Shown { dropped: 2, ..shown(1, 0, Raised::ByHandler) }),
    (Handler::Sink, Shown { dropped: 2, ..shown(1, 1, Raised::ByHandler) }),
  ];
  assert_reports("a_scheduler_with_another_task", Reporter::BusyScheduler, &expected);
}

/// The task drops behind its run and before the log is asked, while the failure waits for the log.
#[test]
fn a_scheduler_with_a_task_that_panics_as_it_drops() {
  let expected = [(Handler::Quiet, shown(1, 1, Raised::NoPanic)), (Handler::Sink, shown(1, 1, Raised::ByHandler))];
  assert_reports("a_scheduler_with_a_task_that_panics_as_it_drops", Reporter::SchedulerOfLoudTask, &expected);
}

#[test]
fn a_thread_of_the_system() {
  assert_reports("a_thread_of_the_system", Reporter::ThreadOfSystem, &FILTER_AND_STREAM);
}

#[test]
fn a_task_of_an_extension_scheduler() {
  assert_reports("a_task_of_an_extension_scheduler", Reporter::ExtensionScheduler, &FILTER_AND_STREAM);
}

#[test]
fn a_published_error() {
  assert_reports("a_published_error", Reporter::PublishedError, &FILTER_AND_STREAM);
}

#[test]
fn a_published_warning() {
  assert_reports("a_published_warning", Reporter::PublishedWarning, &FILTER_AND_STREAM);
}

/// `ActorCell.publish` drops what the event stream throws, and the sink still gets the event.
#[test]
fn the_last_hook_of_an_actor() {
  let expected = [
    (Handler::Quiet, shown(1, 1, Raised::NoPanic)),
    (Handler::Subscriber, shown(1, 1, Raised::NoPanic)),
    (Handler::Sink, shown(1, 1, Raised::ByHandler)),
  ];
  assert_reports("the_last_hook_of_an_actor", Reporter::StoppedActor, &expected);
}

/// The dispatcher reports the refusal, and the send reports what came out of the dispatcher: the
/// refusal again, or the panic of the handler.
#[test]
fn a_mailbox_that_is_refused_twice() {
  let expected = [
    (Handler::Quiet, shown(2, 2, Raised::NoPanic)),
    (Handler::Subscriber, shown(2, 0, Raised::NoPanic)),
    (Handler::Sink, shown(2, 2, Raised::NoPanic)),
  ];
  assert_reports("a_mailbox_that_is_refused_twice", Reporter::RefusedMailbox, &expected);
}

/// The run has no sender. The dispatcher reports the refusal, and the log of the system does.
#[test]
fn a_mailbox_that_is_refused_twice_behind_a_run() {
  let expected = [
    (Handler::Quiet, shown(2, 2, Raised::NoPanic)),
    (Handler::Filter, shown(1, 1, Raised::ByHandler)),
    (Handler::Subscriber, shown(1, 0, Raised::ByHandler)),
    (Handler::Sink, shown(1, 1, Raised::ByHandler)),
  ];
  assert_reports("a_mailbox_that_is_refused_twice_behind_a_run", Reporter::RefusedRun, &expected);
}

/// `TaskExecutor::report_failure_with_cause` leaves the cause out unless the executor asks for it.
#[test]
fn an_executor_that_takes_no_cause() {
  let expected = [(Handler::Quiet, shown(0, 1, Raised::NoPanic)), (Handler::Sink, shown(0, 1, Raised::ByHandler))];
  assert_reports("an_executor_that_takes_no_cause", Reporter::OwnExecutor, &expected);
}

/// The executor writes to the standard error, where no code of the user runs.
#[test]
fn the_executor_on_the_stack_of_the_caller() {
  struct Fault(Arc<()>);

  impl Drop for Fault {
    fn drop(&mut self) {
      panic!("expected panic of the drop of a failure, with {} owners", Arc::strong_count(&self.0));
    }
  }

  in_a_child_process("the_executor_on_the_stack_of_the_caller", || {
    let held = Arc::new(());
    let fault = Box::new(Fault(Arc::clone(&held)));
    InlineTaskExecutor::new().report_failure_with_cause(None, "Fault", Some(fault));
    assert_eq!(Arc::strong_count(&held), 1, "the failure is gone");
  });
}

/// The end of the system goes on behind the shutdown that panics, and behind its report. The
/// subscriber has stopped by then.
#[test]
fn an_executor_that_fails_to_shut_down() {
  let expected = [Handler::Quiet, Handler::Sink].map(|handler| (handler, shown(0, 1, Raised::NoPanic)));
  assert_reports("an_executor_that_fails_to_shut_down", Reporter::TerminatedSystem, &expected);
}

#[test]
fn an_event_of_the_user() {
  let expected =
    [(Handler::Quiet, shown(1, 0, Raised::NoPanic)), (Handler::Subscriber, shown(1, 0, Raised::ByHandler))];
  assert_reports("an_event_of_the_user", Reporter::EventStream, &expected);
}

/// A report that a walk of the model asks for.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "camelCase")]
struct Case {
  reporter: Reporter,
  handler: Handler,
  drop_panics: bool,
}

impl Fields for Shown {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("received", self.received.to_string()),
      ("sunk", self.sunk.to_string()),
      ("dropped", self.dropped.to_string()),
      ("goneEarly", self.gone_early.to_string()),
      ("raised", format!("{:?}", self.raised)),
    ]
  }
}

struct ReportDriver {
  case: Option<Case>,
  shown: Shown,
  trail: Rc<RefCell<Trail>>,
  reports: Rc<RefCell<BTreeSet<Case>>>,
}

impl ReportDriver {
  fn report(&mut self) {
    let case = self.case.expect("the walk has a failure");
    self.shown = report(case.reporter, case.handler, case.drop_panics);
    self.reports.borrow_mut().insert(case);
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> QuintResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for ReportDriver {
  type State = Compared<Shown>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => (self.case, self.shown) = (None, Shown::NOTHING),
      | "failAny" | "failWarning" => self.case = Some(pick(step, "failure")?),
      | "report"
      | "mutantPanicsMeet"
      | "mutantHandlerPanicIsLost"
      | "mutantDropPanicGoesOn"
      | "mutantFailureGoesEarly"
      | "mutantFailureStays"
      | "mutantWarningIsLost" => self.report(),
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ReportDriver {
  type State = Compared<Shown>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<ReportDriver> for Compared<Shown> {
  fn from_driver(driver: &ReportDriver) -> QuintResult<Self> {
    Ok(Self::observed(driver.shown, &driver.trail))
  }
}

fn replay(mode: ReplayMode, step: &str, (samples, steps): (usize, usize)) -> (Differences, BTreeSet<Case>) {
  let (trail, reports) = (Rc::default(), Rc::default());
  let driver =
    ReportDriver { case: None, shown: Shown::NOTHING, trail: Rc::clone(&trail), reports: Rc::clone(&reports) };
  let config = Config {
    test_name: format!("{MAIN}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.to_string(),
    },
  };
  match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  }
  .unwrap_or_else(|error| panic!("{error:#}"));
  let (_, differences) = trail.borrow().outcome();
  let reports = reports.borrow().clone();
  (differences, reports)
}

fn matches_the_spec(mode: ReplayMode) {
  let (differences, reports) = replay(mode, "step", WALKS);
  assert_eq!(differences, Differences::new(), "the report of a failure follows {MAIN}.qnt");
  let sent = [
    Reporter::DispatcherTask,
    Reporter::DispatcherFailure,
    Reporter::DispatcherTaskFailure,
    Reporter::ExecutorFailure,
    Reporter::ExecutorTaskFailure,
    Reporter::SystemScheduler,
    Reporter::StoppedActor,
  ];
  let published =
    [Reporter::ThreadOfSystem, Reporter::ExtensionScheduler, Reporter::PublishedError, Reporter::PublishedWarning];
  let sent = sent.into_iter().flat_map(|reporter| STREAM_AND_SINK.map(|(handler, _)| (reporter, handler)));
  let published = published.into_iter().flat_map(|reporter| FILTER_AND_STREAM.map(|(handler, _)| (reporter, handler)));
  let cases = sent.chain(published);
  let cases =
    cases.flat_map(|(reporter, handler)| [false, true].map(|drop_panics| Case { reporter, handler, drop_panics }));
  assert_eq!(reports, cases.collect(), "the walks make every report");
}

type ExpectedDiff = (&'static str, &'static str, &'static str);

fn rejects_each_mutant(mode: ReplayMode) {
  let mutants: [(&str, &[ExpectedDiff]); 6] = [
    ("PanicsMeet", &[("raised", "Aborted", "ByHandler")]),
    ("HandlerPanicIsLost", &[("raised", "NoPanic", "ByHandler")]),
    ("DropPanicGoesOn", &[("raised", "ByDrop", "NoPanic")]),
    ("FailureGoesEarly", &[("goneEarly", "true", "false")]),
    ("FailureStays", &[("dropped", "0", "1")]),
    ("WarningIsLost", &[("received", "0", "1"), ("raised", "ByDrop", "NoPanic")]),
  ];
  for (mutant, expected) in mutants {
    let (differences, _) = replay(mode, &format!("mutantStep{mutant}"), MUTANT_WALKS);
    assert_eq!(differences, differences_after(&format!("mutant{mutant}"), expected), "walks with mutant{mutant}");
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn failure_report_drop_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn failure_report_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn failure_report_drop_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn failure_report_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
