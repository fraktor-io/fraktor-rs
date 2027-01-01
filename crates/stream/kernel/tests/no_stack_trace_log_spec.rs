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

//! The exceptions of Pekko Streams that mix in `NoStackTrace` are logged on one line (`Logging.scala:1167`, #4051):
//! `StreamTimeoutException.scala:32`, `StreamDetachedException.scala:22`, `TooManySubstreamsOpenException.scala:24`
//! and `Graph.scala:844`. Each test lets the operator raise the failure and prints the event with `StdOutLogger`.

extern crate fraktor_actor;

mod support {
  mod test_system;
  mod test_time;

  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::{
  error, fmt,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex, PoisonError,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{ActorSystem, WeakActorSystem},
    logging::{std_out::StdOutLogger, Error, LogEvent, LogLevel, LogMarker, Warning},
    supervision::NoStackTrace,
  },
  event::EventClass,
};
use fraktor_actor_port::Clock;
use fraktor_stream_kernel::kernel::{
  async_map::map_async::MapAsyncStage,
  async_time::{
    restart::{RestartLogSettings, RestartSettings, RestartSource},
    timers::CompletionTimeoutStage,
    SharedClock, StageTimerRegistry,
  },
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::{junction::Partition, GraphFlow, GraphFragment},
  interpreter::{Connection, GraphInterpreter},
  materializer::StreamMaterializer,
  shape::InletId,
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use support::{TestSystem, TestTime};

/// What `StdOutLogger` prints for one event, whether the event has a cause, and whether it calls that cause a
/// `NoStackTrace`. For a warning the logger prints no cause (`Logging.scala:1044-1058`).
#[derive(Clone, Debug)]
struct Printed {
  text: String,
  has_cause: bool,
  is_no_stack_trace: bool,
}

#[derive(Default)]
struct Capture(Mutex<Vec<String>>);

impl StdOutLogger for Capture {
  fn println(&self, line: &str) {
    self.0.lock().unwrap_or_else(PoisonError::into_inner).push(line.to_owned());
  }
}

impl Printed {
  fn of(event: &dyn LogEvent) -> Self {
    let logger = Capture::default();
    logger.print(event);
    let lines = logger.0.into_inner().unwrap_or_else(PoisonError::into_inner);
    let has_cause = event.cause_name().is_some();
    Self { text: lines.join("\n"), has_cause, is_no_stack_trace: event.cause_is_no_stack_trace() }
  }
}

/// An actor system whose errors and warnings are printed.
struct Bench {
  _system: ActorSystem,
  supervisor: StreamSupervisor,
  handle: WeakActorSystem,
  materializer: StreamMaterializer,
  printed: Arc<Mutex<Vec<Printed>>>,
}

impl Bench {
  fn start(name: &str) -> Self {
    let (mut system, supervisor) = TestSystem::start(name);
    let printed: Arc<Mutex<Vec<Printed>>> = Arc::default();
    let sink = Arc::clone(&printed);
    let logger = system.function_ref("printer", move |_sender, message| {
      let error = message.downcast_ref::<Error>().map(|event| Printed::of(event));
      let event = error.or_else(|| message.downcast_ref::<Warning>().map(|event| Printed::of(event)));
      sink.lock().expect("the printed events").extend(event);
    });
    for class in [EventClass::of::<Error>(), EventClass::of::<Warning>()] {
      system.event_stream().subscribe(Some(logger.clone()), class);
    }
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let handle = system.downgrade();
    Self { _system: system, supervisor, handle, materializer, printed }
  }

  /// Waits for the first event whose text contains `text`.
  fn printed(&self, text: &str) -> Printed {
    let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(5));
    loop {
      self.handle.run_until_idle();
      let printed = self.printed.lock().expect("the printed events").clone();
      if let Some(found) = printed.iter().find(|printed| printed.text.contains(text)) {
        return found.clone();
      }
      assert!(Instant::now() < deadline, "[{text}] is not among {printed:?}");
      thread::sleep(TestTime::dilated(Duration::from_millis(1)));
    }
  }

  fn assert_one_line(&self, text: &str, class: &str) {
    let printed = self.printed(text);
    assert!(printed.is_no_stack_trace, "{printed:?}");
    assert_eq!(printed.text.lines().count(), 1, "{printed:?}");
    assert!(printed.text.contains(class), "{printed:?}");
  }
}

fn failure_of<Out: Clone + Send + Sync + 'static>(source: Source<Out, NotUsed>, bench: &Bench) {
  source.run_with(&Sink::ignore(), &bench.materializer).map(drop).expect("materialized");
}

#[test]
fn a_stream_timeout_is_logged_on_one_line() {
  let bench = Bench::start("NoStackTrace-Timeout");
  failure_of(Source::<i32, _>::failed(timed_out()).log("timed"), &bench);
  bench.assert_one_line("[timed] Upstream failed.", "StreamTimeoutError");
}

#[test]
fn too_many_open_substreams_are_logged_on_one_line() {
  let bench = Bench::start("NoStackTrace-GroupBy");
  failure_of(
    Source::from_vec(vec![1, 2]).group_by(1, |element| *element, false).merge_substreams().log("grouped"),
    &bench,
  );
  bench.assert_one_line("[grouped] Upstream failed.", "TooManySubstreamsOpenError");
}

struct Silent;

impl InHandler for Silent {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl OutHandler for Silent {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct ManualClock(AtomicU64);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_millis(self.0.load(Ordering::SeqCst))
  }
}

/// Keeps the failure that reaches it.
struct FailureInlet(Arc<Mutex<Option<StreamError>>>);

impl InHandler for FailureInlet {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    *self.0.lock().expect("the failure") = Some(error);
    Ok(())
  }
}

/// What `completionTimeout` fails with once its time is over (`Timers.scala:94`).
fn timed_out() -> StreamError {
  let clock = Arc::new(ManualClock(AtomicU64::new(1_000)));
  let registry = StageTimerRegistry::new(SharedClock::new(clock.clone()));
  let failure = Arc::default();
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(Silent));
  let timed = CompletionTimeoutStage::new(Duration::from_millis(300)).build_stage_logic(1, 0, 1, &registry);
  let mut sink = StageLogic::new(vec![1], vec![]);
  sink.set_in_handler(0, Box::new(FailureInlet(Arc::clone(&failure))));
  let connections = vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))];
  let mut interpreter = GraphInterpreter::new(vec![source, timed, sink], connections);
  interpreter.init();
  interpreter.execute(100);
  clock.0.fetch_add(300, Ordering::SeqCst);
  registry.fire_due(&mut interpreter, 100);
  let failure = failure.lock().expect("the failure").take();
  failure.expect("the stage has timed out")
}

/// What a callback of a stage that has stopped answers (`GraphStage.scala:1676-1678`).
fn detached() -> StreamError {
  let mut source = StageLogic::new(vec![], vec![0]);
  let callback = source.async_callback(|_cx, _event: u8| Ok(()));
  source.set_out_handler(0, Box::new(Silent));
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_in_handler(0, Box::new(Silent));
  let connection = Connection::new(Some((0, 0)), Some((1, 0)));
  let mut interpreter = GraphInterpreter::new(vec![source, sink], vec![connection]);
  interpreter.init();
  interpreter.invoke_stage_callback(0, |cx| {
    cx.complete_stage();
    Ok(())
  });
  interpreter.execute(100);
  callback.invoke_with_feedback(1).value().expect("an answer").expect_err("the stage has stopped")
}

#[test]
fn a_detached_stream_is_logged_on_one_line() {
  let bench = Bench::start("NoStackTrace-Detached");
  failure_of(Source::<i32, _>::failed(detached()).log("detached"), &bench);
  bench.assert_one_line("[detached] Upstream failed.", "StreamDetachedError");
  failure_of(Source::<i32, _>::failed(detached()).log_with_marker("marked", |_| LogMarker::new("marker")), &bench);
  bench.assert_one_line("[marked] Upstream failed.", "StreamDetachedError");
}

/// The decider stops the stage (`Graph.scala:889-900`), and the `log` behind it reports the failure.
#[test]
fn a_partition_out_of_bounds_is_logged_on_one_line() {
  let bench = Bench::start("NoStackTrace-Partition");
  let partition = |n| GraphFragment::from_stage(Partition::new(n, |_: &i32| 5).expect("partition"));
  let logged = Flow::from_graph(GraphFlow::identity()).via_stage(Flow::<i32, i32, NotUsed>::log("partitioned"));
  let sink = Sink::combine(vec![logged.to_mat(Sink::ignore(), |_, _| NotUsed)], partition);
  Source::from_vec(vec![1]).run_with(&sink, &bench.materializer).map(drop).expect("materialized");
  bench.assert_one_line("[partitioned] Upstream failed.", "PartitionOutOfBoundsError");
}

/// Fails its stage by what the handler returns.
struct Failing(StreamError);

impl OutHandler for Failing {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Err(self.0.clone())
  }
}

/// The interpreter logs what the code of a stage throws (`GraphInterpreter.scala:454-471`).
#[test]
fn the_interpreter_logs_a_marked_failure_on_one_line() {
  for (level, tag) in [(LogLevel::Error, "[ERROR]"), (LogLevel::Warning, "[WARN]")] {
    for (error, is_no_stack_trace) in both() {
      let bench = Bench::start("NoStackTrace-Interpreter");
      let mut source = StageLogic::new(vec![], vec![0]);
      source.set_label("failing");
      source.set_attributes(&Attributes::log_levels(LogLevel::Off, LogLevel::Off, level));
      source.set_out_handler(0, Box::new(Failing(error)));
      let mut sink = StageLogic::new(vec![0], vec![]);
      sink.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
      sink.set_in_handler(0, Box::new(Silent));
      let connection = Connection::new(Some((0, 0)), Some((1, 0)));
      let interpreter = GraphInterpreter::new(vec![source, sink], vec![connection]);
      let mut interpreter = interpreter.with_supervisor(bench.supervisor.clone());
      interpreter.init();
      interpreter.execute(100);
      let printed = bench.printed("Error in stage [failing]: boom");
      assert!(printed.text.starts_with(tag), "{printed:?}");
      assert!(printed.has_cause, "{printed:?}");
      assert_eq!(printed.is_no_stack_trace, is_no_stack_trace);
      let one_line = is_no_stack_trace || level == LogLevel::Warning;
      assert_eq!(printed.text.lines().count() == 1, one_line, "{printed:?}");
    }
  }
}

/// A warning about a restart leaves a `NoStackTrace` out, and an error carries it (`RestartFlow.scala:232-245`).
#[test]
fn a_restart_after_a_marked_failure_is_logged_on_one_line() {
  for level in [LogLevel::Error, LogLevel::Warning] {
    for (error, is_no_stack_trace) in both() {
      let bench = Bench::start("NoStackTrace-Restart");
      let minute = Duration::from_secs(60);
      let settings = RestartSettings::new(minute, minute, 0.0).with_log_settings(RestartLogSettings::new(level));
      failure_of(
        RestartSource::on_failures_with_backoff(settings, move || Source::<i32, _>::failed(error.clone())),
        &bench,
      );
      let printed = bench.printed("Restarting stream due to failure [1]: boom");
      assert_eq!(printed.has_cause, !is_no_stack_trace || level == LogLevel::Error, "{printed:?}");
      let one_line = is_no_stack_trace || level == LogLevel::Warning;
      assert_eq!(printed.text.lines().count() == 1, one_line, "{printed:?}");
    }
  }
}

/// An error of an application, which may be declared a `NoStackTrace` or not.
#[derive(Debug)]
struct Boom;

impl fmt::Display for Boom {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("boom")
  }
}

impl error::Error for Boom {}

impl NoStackTrace for Boom {}

/// The error with the mark and without it, and whether it has the mark.
fn both() -> [(StreamError, bool); 2] {
  [(StreamError::no_stack_trace(Boom), true), (StreamError::from_error(Boom), false)]
}

/// The mark comes with the failure: the same error without it has a stack trace.
#[test]
fn only_a_marked_failure_is_logged_on_one_line() {
  for (error, is_no_stack_trace) in both() {
    assert_eq!(StreamError::from_error(error.clone()).is_no_stack_trace(), is_no_stack_trace);
    assert_eq!(StreamError::no_stack_trace(error.clone()).is_no_stack_trace(), is_no_stack_trace);
    let bench = Bench::start("NoStackTrace-Mark");
    failure_of(Source::<i32, _>::failed(error.clone()).log("plain"), &bench);
    let printed = bench.printed("[plain] Upstream failed.");
    assert_eq!(printed.is_no_stack_trace, is_no_stack_trace);
    assert_eq!(printed.text.lines().count() == 1, is_no_stack_trace, "{printed:?}");

    let resumed = MapAsyncStage::new(1, move |_: i32| {
      let error = error.clone();
      Ok(async move { Err::<i32, _>(error) })
    });
    let stage = resumed.expect("a stage").with_supervision_decider(SupervisionDecider::resuming());
    failure_of(Source::from_vec(vec![1]).via_stage(stage), &bench);
    assert_eq!(bench.printed("Supervision strategy resumed").is_no_stack_trace, is_no_stack_trace);
  }
}
