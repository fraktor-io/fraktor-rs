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

//! The logs of what goes wrong in a stage: `GraphInterpreter.scala:369`, `:454-471` and `:866`,
//! with the upstream tests `ActorGraphInterpreterSpec.scala:225-247` and
//! `GraphInterpreterFailureModesSpec.scala:112-123`.

extern crate fraktor_actor;

#[expect(dead_code, reason = "shared test support modules expose helpers used by sibling specs")]
mod support {
  mod log_probe;
  mod test_system;
  mod test_time;

  pub(super) use log_probe::{CapturedLog, LogProbe};
  pub(super) use test_system::TestSystem;
}

use std::{any::type_name, error::Error, fmt, sync::Arc};

use fraktor_actor_kernel::kernel::actor::{actor_system::ActorSystem, logging::LogLevel, setup::ActorSystemSetup};
use fraktor_stream_domain::supervision::SupervisionDirective;
use fraktor_stream_kernel::kernel::{
  async_map::{
    map_async::MapAsyncStage,
    map_async_partitioned::{MapAsyncPartitionedStage, PartitionOrder},
    map_async_unordered::MapAsyncUnorderedStage,
  },
  attributes::Attributes,
  boundary::{Subscriber, Subscription},
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::{GraphDsl, GraphStage, TypedFlow},
  interpreter::{Connection, GraphInterpreter},
  materializer::{MaterializerSettings, StreamMaterializer},
  operators::{DoOnFirstStage, FlowStage, TypedFlowStage},
  shape::{FlowShape, Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use support::{CapturedLog, LogProbe, TestSystem};

type Handler = fn(&mut StageContext<'_>) -> Result<(), StreamError>;

/// A source that runs these functions as its `preStart`, `onPull` and `postStop`.
#[derive(Clone, Copy)]
struct FailingSource {
  pre_start: Handler,
  on_pull: Handler,
  post_stop: fn() -> Result<(), StreamError>,
}

impl FailingSource {
  /// Completes at the first pull.
  const QUIET: Self = Self {
    pre_start: |_cx| Ok(()),
    on_pull: |cx| {
      cx.complete_stage();
      Ok(())
    },
    post_stop: || Ok(()),
  };

  const fn on_pull(on_pull: Handler) -> Self {
    Self { on_pull, ..Self::QUIET }
  }
}

fn boom(_cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  Err(StreamError::from_message("boom"))
}

struct FailingOut(Handler);

impl OutHandler for FailingOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    (self.0)(cx)
  }
}

impl GraphStage for FailingSource {
  type Shape = Outlet<i32>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _ins: Vec<usize>,
    outs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), outs);
    logic.set_label("failing");
    logic.set_pre_start(self.pre_start);
    logic.set_out_handler(0, Box::new(FailingOut(self.on_pull)));
    logic.set_post_stop_fallible(self.post_stop);
    Ok((logic, NotUsed))
  }
}

struct PullingSink;

struct Ignore;

impl InHandler for Ignore {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.grab::<i32>(InletId::new(0)).map(drop)
  }
}

impl GraphStage for PullingSink {
  type Shape = Inlet<i32>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    ins: Vec<usize>,
    _outs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(ins, Vec::new());
    logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    logic.set_in_handler(0, Box::new(Ignore));
    Ok((logic, NotUsed))
  }
}

/// `source` under `attributes`, `flow` when given, and a sink that pulls once.
fn graph_of<F>(source: FailingSource, attributes: Attributes, flow: Option<F>) -> GraphInterpreter
where
  F: GraphStage<Shape = FlowShape<i32, i32>>,
{
  let mut dsl = GraphDsl::new();
  let mut outlet = dsl.add_with_attributes(source, attributes);
  let sink = dsl.add(PullingSink);
  if let Some(flow) = flow {
    let flow = dsl.add(flow);
    dsl.connect(outlet, flow.inlet()).expect("wire");
    outlet = flow.outlet();
  }
  dsl.connect(outlet, sink).expect("wire");
  dsl.build_closed().expect("graph").materialize(&MaterializationEnv::empty()).expect("stages").0
}

/// Runs `source` in an actor system under `attributes` and returns what was logged, waiting for
/// `expected` logs.
fn logs_of(name: &str, attributes: Attributes, source: FailingSource, expected: usize) -> Vec<CapturedLog> {
  run(name, graph_of(source, attributes, None::<TypedFlow<FailingFlow>>), expected)
}

fn run(name: &str, interpreter: GraphInterpreter, expected: usize) -> Vec<CapturedLog> {
  let (mut system, supervisor): (ActorSystem, _) = TestSystem::start(name);
  let probe = LogProbe::attach(&mut system);
  let mut interpreter = interpreter.with_supervisor(supervisor);
  interpreter.init();
  interpreter.execute(100);
  assert!(interpreter.is_completed());
  probe.wait_for(expected)
}

fn on_failure(level: LogLevel) -> Attributes {
  Attributes::log_levels(LogLevel::Off, LogLevel::Off, level)
}

/// The level, the message and the cause of each log.
fn summary(logs: &[CapturedLog]) -> Vec<(LogLevel, &str, Option<&str>)> {
  logs.iter().map(|log| (log.level, log.message.as_str(), log.cause_message.as_deref())).collect()
}

#[test]
fn an_error_returned_by_a_handler_is_logged_with_its_cause() {
  let logs = logs_of("StageErrorLog-1", Attributes::none(), FailingSource::on_pull(boom), 1);
  assert_eq!(summary(&logs), [(LogLevel::Error, "Error in stage [failing]: boom", Some("boom"))]);
}

#[test]
fn a_panic_of_a_handler_is_logged() {
  let logs = logs_of("StageErrorLog-2", Attributes::none(), FailingSource::on_pull(|_cx| panic!("kaboom")), 1);
  assert_eq!(summary(&logs), [(LogLevel::Error, "Error in stage [failing]: kaboom", Some("kaboom"))]);
}

// ActorGraphInterpreter must: be able to properly report errors if an error happens for an already
// completed stage
#[test]
fn be_able_to_properly_report_errors_if_an_error_happens_for_an_already_completed_stage() {
  let push_after_completion: Handler = |cx| {
    cx.complete_stage();
    cx.push(OutletId::new(0), -1).map_err(StreamError::from_protocol)
  };
  let logs = logs_of("StageErrorLog-3", Attributes::none(), FailingSource::on_pull(push_after_completion), 1);
  let [log] = logs.as_slice() else { panic!("one log, got {logs:?}") };
  assert_eq!(log.level, LogLevel::Error);
  assert!(log.message.starts_with("Error in stage [failing]: port protocol violation"), "{}", log.message);
}

// GraphInterpreter must: handle failure in postStop (`Error during postStop in [stage]`)
#[test]
fn handle_failure_in_post_stop() {
  // `onFailure` is for the errors of port events: the start and the stop are logged as errors.
  let failing = FailingSource { post_stop: || Err(StreamError::from_message("late")), ..FailingSource::QUIET };
  let logs = logs_of("StageErrorLog-4", on_failure(LogLevel::Off), failing, 1);
  assert_eq!(summary(&logs), [(LogLevel::Error, "Error during postStop in [failing]: late", Some("late"))]);
  let panicking = FailingSource { post_stop: || panic!("late panic"), ..FailingSource::QUIET };
  let logs = logs_of("StageErrorLog-5", Attributes::none(), panicking, 1);
  assert_eq!(summary(&logs), [(LogLevel::Error, "Error during postStop in [failing]: late panic", Some("late panic"))]);
}

/// Panics when it is dropped.
struct Clinging;

impl Drop for Clinging {
  fn drop(&mut self) {
    panic!("not yet")
  }
}

impl OutHandler for Clinging {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete_stage();
    Ok(())
  }
}

/// The JVM has no destructors. Here the release of the handler is part of the end of its stage (#3885).
#[test]
fn a_panic_in_the_drop_of_a_handler_is_logged_like_a_failure_in_post_stop() {
  let mut clinging = StageLogic::new(vec![], vec![0]);
  clinging.set_label("clinging");
  clinging.set_out_handler(0, Box::new(Clinging));
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
  sink.set_in_handler(0, Box::new(Ignore));
  let connection = Connection::new(Some((0, 0)), Some((1, 0)));
  let logs = run("StageErrorLog-Drop", GraphInterpreter::new(vec![clinging, sink], vec![connection]), 1);
  assert_eq!(summary(&logs), [(LogLevel::Error, "Error during postStop in [clinging]: not yet", Some("not yet"))]);
}

/// Leaves the element in its connection.
struct Reluctant;

impl InHandler for Reluctant {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// `finish` clears the connections behind the stages (`GraphInterpreter.scala:398-409`). The receiver of the
/// element is the stage that the log names (#3885).
#[test]
fn a_panic_in_the_drop_of_an_element_is_logged_for_its_receiver() {
  let (mut system, supervisor) = TestSystem::start("StageErrorLog-Element");
  let probe = LogProbe::attach(&mut system);
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_label("source");
  source.set_out_handler(
    0,
    Box::new(FailingOut(|cx| cx.push(OutletId::new(0), Clinging).map_err(StreamError::from_protocol))),
  );
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_label("reluctant");
  sink.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
  sink.set_in_handler(0, Box::new(Reluctant));
  let connection = Connection::new(Some((0, 0)), Some((1, 0)));
  let mut interpreter = GraphInterpreter::new(vec![source, sink], vec![connection]).with_supervisor(supervisor);
  interpreter.init();
  interpreter.execute(100);
  assert_eq!(summary(&probe.wait_for(0)), []);
  interpreter.finish();
  let expected = [(LogLevel::Error, "Error during postStop in [reluctant]: not yet", Some("not yet"))];
  assert_eq!(summary(&probe.wait_for(1)), expected);
}

#[test]
fn a_failure_in_pre_start_is_logged_as_an_error() {
  let failing = FailingSource { pre_start: boom, ..FailingSource::QUIET };
  let logs = logs_of("StageErrorLog-6", on_failure(LogLevel::Off), failing, 1);
  assert_eq!(summary(&logs), [(LogLevel::Error, "Error during preStart in [failing]: boom", Some("boom"))]);
}

#[test]
fn the_on_failure_level_of_the_stage_applies() {
  for (level, cause) in [(LogLevel::Warning, Some("boom")), (LogLevel::Info, None), (LogLevel::Debug, None)] {
    let name = format!("StageErrorLog-{level:?}");
    let logs = logs_of(&name, on_failure(level), FailingSource::on_pull(boom), 1);
    assert_eq!(summary(&logs), [(level, "Error in stage [failing]: boom", cause)]);
  }
  let logs = logs_of("StageErrorLog-Off", on_failure(LogLevel::Off), FailingSource::on_pull(boom), 0);
  assert_eq!(summary(&logs), []);
}

/// Pushes one element when pulled.
const ONE_ELEMENT: FailingSource =
  FailingSource::on_pull(|cx| cx.push(OutletId::new(0), 1).map_err(StreamError::from_protocol));

/// `doOnFirst` whose decider throws, with `attributes` of its own.
fn failing_do_on_first(attributes: &Attributes) -> TypedFlow<FirstElement> {
  let throwing = Attributes::supervision_strategy(SupervisionDecider::new(|_| panic!("boom")));
  TypedFlow::new(FirstElement(DoOnFirstStage::new(|_| panic!("ignored")).with_attributes(throwing.and(attributes))))
}

/// `activeStage.attributes` (`GraphInterpreter.scala:457-460`) includes what the stage itself has.
#[test]
fn the_on_failure_level_that_the_stage_itself_has_applies() {
  let logs = |name: &str, level, expected| {
    run(name, graph_of(ONE_ELEMENT, Attributes::none(), Some(failing_do_on_first(&on_failure(level)))), expected)
  };
  let warning = logs("StageErrorLog-Own", LogLevel::Warning, 1);
  assert_eq!(summary(&warning), [(LogLevel::Warning, "Error in stage [doOnFirst]: boom", Some("boom"))]);
  assert_eq!(summary(&logs("StageErrorLog-OwnOff", LogLevel::Off, 0)), []);
}

/// The attributes of the stage are more specific than those around it.
#[test]
fn the_on_failure_level_of_the_stage_itself_wins_over_the_one_around_it() {
  let flow = failing_do_on_first(&on_failure(LogLevel::Info)).with_attributes(on_failure(LogLevel::Off));
  let logs = run("StageErrorLog-Inner", graph_of(ONE_ELEMENT, Attributes::none(), Some(flow)), 1);
  assert_eq!(summary(&logs), [(LogLevel::Info, "Error in stage [doOnFirst]: boom", None)]);
}

/// `GraphStageLogic.toString` (`GraphStage.scala:1870-1880`) appends the name of the attributes.
#[test]
fn a_log_names_the_stage_and_its_name_attribute() {
  let named = Attributes::name("mine");
  let logs = logs_of("StageErrorLog-Name", named.clone(), FailingSource::on_pull(boom), 1);
  assert_eq!(summary(&logs), [(LogLevel::Error, "Error in stage [failing-mine]: boom", Some("boom"))]);
  let logs =
    run("StageErrorLog-OwnName", graph_of(ONE_ELEMENT, Attributes::none(), Some(failing_do_on_first(&named))), 1);
  assert_eq!(summary(&logs), [(LogLevel::Error, "Error in stage [doOnFirst-mine]: boom", Some("boom"))]);
}

/// Without a label the type of the stage stands for `getClass.getName`.
#[test]
fn a_log_names_the_type_of_a_stage_without_a_label() {
  let flow = TypedFlow::new(UnlabelledFlow).with_attributes(Attributes::name("mine"));
  let logs = run("StageErrorLog-Type", graph_of(FailingSource::QUIET, Attributes::none(), Some(flow)), 1);
  let message = format!("Error in stage [{}-mine]: boom", type_name::<UnlabelledFlow>());
  assert_eq!(summary(&logs), [(LogLevel::Error, message.as_str(), Some("boom"))]);
}

/// `Logging(mat.system.eventStream, self)` (`ActorGraphInterpreter.scala:691`): `self` is the actor
/// that runs the island, also for an error of `preStart`.
#[test]
fn the_source_of_a_log_is_the_actor_that_runs_the_stage() {
  for failing in [FailingSource::on_pull(boom), FailingSource { pre_start: boom, ..FailingSource::QUIET }] {
    let (mut system, supervisor) = TestSystem::start("StageErrorLog-Source");
    let probe = LogProbe::attach(&mut system);
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let interpreter = graph_of(failing, Attributes::none(), None::<TypedFlow<FailingFlow>>);
    let island = materializer.materialize_interpreter(interpreter, None).expect("hosted");
    let logs = probe.wait_for(1);
    let [log] = logs.as_slice() else { panic!("one log, got {logs:?}") };
    assert_eq!(log.source, island.path().to_string());
  }
}

/// `finish` finalizes every stage that still runs (`GraphInterpreter.scala:381-392`).
#[test]
fn a_failure_in_post_stop_of_an_aborted_stage_is_logged() {
  let (mut system, supervisor) = TestSystem::start("StageErrorLog-Abort");
  let probe = LogProbe::attach(&mut system);
  let waiting =
    FailingSource { post_stop: || Err(StreamError::from_message("late")), ..FailingSource::on_pull(|_| Ok(())) };
  let interpreter = graph_of(waiting, on_failure(LogLevel::Off), None::<TypedFlow<FailingFlow>>);
  let mut interpreter = interpreter.with_supervisor(supervisor);
  interpreter.init();
  interpreter.execute(100);
  assert_eq!(summary(&probe.wait_for(0)), []);
  interpreter.try_abort(StreamError::from_message("aborted"));
  let expected = [(LogLevel::Error, "Error during postStop in [failing]: late", Some("late"))];
  assert_eq!(summary(&probe.wait_for(1)), expected);
}

/// The interpreter runs on after a stage has stopped, so what the attributes of the stage hold must
/// go with the stage. The log of its `postStop` still has the name from them.
#[test]
fn a_stopped_stage_keeps_its_name_but_not_the_decider_of_its_attributes() {
  let (mut system, supervisor) = TestSystem::start("StageErrorLog-Release");
  let probe = LogProbe::attach(&mut system);
  let resource = Arc::new(());
  let held = Arc::downgrade(&resource);
  let decider = SupervisionDecider::new(move |_| {
    let _held = &resource;
    SupervisionDirective::Stop
  });
  let attributes = Attributes::supervision_strategy(decider).and(&Attributes::name("mine"));
  let source = FailingSource { post_stop: || Err(StreamError::from_message("late")), ..FailingSource::QUIET };
  let mut interpreter = graph_of(source, attributes, None::<TypedFlow<FailingFlow>>).with_supervisor(supervisor);
  interpreter.init();
  interpreter.execute(100);
  let expected = [(LogLevel::Error, "Error during postStop in [failing-mine]: late", Some("late"))];
  assert_eq!(summary(&probe.wait_for(1)), expected);
  assert!(held.upgrade().is_none(), "the stopped stage holds the decider");
  drop(interpreter);
}

/// A stage that calls `failStage` itself reports nothing: only an uncaught error is logged.
#[test]
fn fail_stage_logs_nothing() {
  let failing: Handler = |cx| {
    cx.fail_stage(StreamError::from_message("expected"));
    Ok(())
  };
  let logs = logs_of("StageErrorLog-7", Attributes::none(), FailingSource::on_pull(failing), 0);
  assert_eq!(summary(&logs), []);
}

#[derive(Debug)]
struct Unprintable;

impl fmt::Display for Unprintable {
  fn fmt(&self, _f: &mut fmt::Formatter<'_>) -> fmt::Result {
    panic!("no text")
  }
}

impl Error for Unprintable {}

/// `logs_of` checks that the stage failed although its error cannot be formatted.
#[test]
fn an_error_that_cannot_be_formatted_still_fails_the_stage() {
  let failing = FailingSource::on_pull(|_cx| Err(StreamError::from_error(Unprintable)));
  let logs = logs_of("StageErrorLog-8", Attributes::none(), failing, 0);
  assert_eq!(summary(&logs), []);
}

/// Fails at its first pull.
#[derive(Clone)]
struct FailingFlow;

/// `doOnFirst` with its element type.
#[derive(Clone)]
struct FirstElement(DoOnFirstStage<i32>);

impl TypedFlowStage for FirstElement {
  type In = i32;
  type Out = i32;
}

impl FlowStage for FirstElement {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    self.0.create_logic_and_materialized_value(in_conn, out_conn, cx)
  }
}

/// Fails like [`FailingFlow`] but has no label.
#[derive(Clone)]
struct UnlabelledFlow;

fn failing_logic(in_conn: usize, out_conn: usize) -> StageLogic {
  let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
  logic.set_in_handler(0, Box::new(NeverPushed));
  logic.set_out_handler(0, Box::new(FailingOut(boom)));
  logic
}

struct NeverPushed;

impl InHandler for NeverPushed {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl TypedFlowStage for FailingFlow {
  type In = i32;
  type Out = i32;
}

impl FlowStage for FailingFlow {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = failing_logic(in_conn, out_conn);
    logic.set_label("failing");
    Ok((logic, NotUsed))
  }
}

impl TypedFlowStage for UnlabelledFlow {
  type In = i32;
  type Out = i32;
}

impl FlowStage for UnlabelledFlow {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    Ok((failing_logic(in_conn, out_conn), NotUsed))
  }
}

/// Requests everything and ignores the signals.
struct Greedy;

impl Subscriber<i32> for Greedy {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.request(i64::MAX)
  }

  fn on_next(&self, _element: i32) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, _error: StreamError) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

/// `Source::via_stage` hosts its stage in an island actor below the stream supervisor, so every
/// stage error log (`preStart`, `onPull`, `postStop`) names that actor as its source
/// (`ActorGraphInterpreter.scala:691`, #2605).
#[test]
fn the_source_of_a_via_stage_log_is_the_actor_that_runs_the_stage() {
  #[derive(Clone, Copy)]
  struct ConfigurableFlow {
    pre_start: Handler,
    on_pull: Handler,
    post_stop: fn() -> Result<(), StreamError>,
  }
  impl TypedFlowStage for ConfigurableFlow {
    type In = i32;
    type Out = i32;
  }
  impl FlowStage for ConfigurableFlow {
    type Mat = NotUsed;

    fn create_logic_and_materialized_value(
      &self,
      in_conn: usize,
      out_conn: usize,
      _cx: &CreateContext<'_>,
    ) -> Result<(StageLogic, NotUsed), StreamError> {
      let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
      logic.set_label("failing");
      logic.set_pre_start(self.pre_start);
      logic.set_in_handler(0, Box::new(NeverPushed));
      logic.set_out_handler(0, Box::new(FailingOut(self.on_pull)));
      logic.set_post_stop_fallible(self.post_stop);
      Ok((logic, NotUsed))
    }
  }
  let quiet = ConfigurableFlow {
    pre_start: |_| Ok(()),
    on_pull: |cx| {
      cx.complete_stage();
      Ok(())
    },
    post_stop: || Ok(()),
  };
  let cases = [
    ConfigurableFlow { on_pull: boom, ..quiet },
    ConfigurableFlow { pre_start: boom, ..quiet },
    ConfigurableFlow { post_stop: || Err(StreamError::from_message("late")), ..quiet },
  ];
  for stage in cases {
    let (mut system, supervisor) = TestSystem::start("StageErrorLog-ViaSource");
    let probe = LogProbe::attach(&mut system);
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let source = Source::from_vec(vec![1]).via_stage(stage);
    source.run_with(&Sink::from_subscriber(Arc::new(Greedy)), &materializer).expect("materialized");
    let logs = probe.wait_for(1);
    let [log] = logs.as_slice() else { panic!("one log, got {logs:?}") };
    let supervisor_path = supervisor.actor_ref().path().to_string();
    assert_ne!(log.source, supervisor_path, "log source must be the island actor, not the supervisor");
    assert!(
      log.source.starts_with(&format!("{supervisor_path}/")),
      "expected island actor path below {supervisor_path}, got {}",
      log.source
    );
  }
}

/// `Source::via_stage` runs its stage in an interpreter of its own, which no supervisor hosts.
#[test]
fn a_stage_attached_by_via_stage_logs_at_its_level() {
  for (level, cause) in [(LogLevel::Error, Some("boom")), (LogLevel::Info, None)] {
    let (mut system, supervisor) = TestSystem::start("StageErrorLog-Via");
    let probe = LogProbe::attach(&mut system);
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let source = Source::from_vec(vec![1]).via_stage(FailingFlow).with_attributes(on_failure(level));
    source.run_with(&Sink::from_subscriber(Arc::new(Greedy)), &materializer).expect("materialized");
    assert_eq!(summary(&probe.wait_for(1)), [(level, "Error in stage [failing]: boom", cause)]);
  }
}

/// `pekko.stream.materializer.stage-errors-default-log-level` (`reference.conf:57-60`,
/// `Attributes.scala:719-733`, #2577) sets the default log level for stages without a
/// `LogLevels` attribute, while an explicit `LogLevels` attribute on the stage still wins.
#[test]
fn configured_stage_errors_default_log_level_applies_and_stage_attribute_wins() {
  // Warning default applies when stage has no LogLevels attribute.
  let setup = ActorSystemSetup::empty().with_setup(
    MaterializerSettings::defaults().with_stage_errors_default_log_level_str("warning").expect("parse warning"),
  );
  let (mut system, supervisor) = TestSystem::start_with_setup("StageErrorLog-CfgWarn", setup);
  let probe = LogProbe::attach(&mut system);
  let mut interpreter = graph_of(FailingSource::on_pull(boom), Attributes::none(), None::<TypedFlow<FailingFlow>>)
    .with_supervisor(supervisor);
  interpreter.init();
  interpreter.execute(100);
  assert_eq!(summary(&probe.wait_for(1)), [(LogLevel::Warning, "Error in stage [failing]: boom", Some("boom"))]);

  // Off default logs nothing when stage has no LogLevels attribute.
  let setup = ActorSystemSetup::empty()
    .with_setup(MaterializerSettings::defaults().with_stage_errors_default_log_level(LogLevel::Off));
  let (mut system, supervisor) = TestSystem::start_with_setup("StageErrorLog-CfgOff", setup);
  let probe = LogProbe::attach(&mut system);
  let mut interpreter = graph_of(FailingSource::on_pull(boom), Attributes::none(), None::<TypedFlow<FailingFlow>>)
    .with_supervisor(supervisor);
  interpreter.init();
  interpreter.execute(100);
  assert_eq!(summary(&probe.wait_for(0)), []);

  // Explicit LogLevels attribute on the stage wins over configured Off default.
  let setup = ActorSystemSetup::empty()
    .with_setup(MaterializerSettings::defaults().with_stage_errors_default_log_level(LogLevel::Off));
  let (mut system, supervisor) = TestSystem::start_with_setup("StageErrorLog-CfgWin", setup);
  let probe = LogProbe::attach(&mut system);
  let mut interpreter =
    graph_of(FailingSource::on_pull(boom), on_failure(LogLevel::Info), None::<TypedFlow<FailingFlow>>)
      .with_supervisor(supervisor);
  interpreter.init();
  interpreter.execute(100);
  assert_eq!(summary(&probe.wait_for(1)), [(LogLevel::Info, "Error in stage [failing]: boom", None)]);
}

/// `MapAsync`, `MapAsyncUnordered`, and `MapAsyncPartitioned` use the configured
/// `stage-errors-default-log-level` when logging resumed supervision failures (#2577).
#[test]
fn async_map_operators_use_configured_stage_errors_default_log_level() {
  use std::future::ready;
  let setup = ActorSystemSetup::empty()
    .with_setup(MaterializerSettings::defaults().with_stage_errors_default_log_level(LogLevel::Warning));
  let (mut system, supervisor) = TestSystem::start_with_setup("StageErrorLog-AsyncMapDefault", setup);
  let probe = LogProbe::attach(&mut system);
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  let resume = Attributes::supervision_strategy(SupervisionDecider::resuming());

  let map_async =
    MapAsyncStage::new(1, |_: i32| Ok(ready(Err::<i32, _>(StreamError::from_message("ma-boom"))))).unwrap();
  Source::single(1)
    .via_stage(map_async)
    .with_attributes(resume.clone())
    .run_with(&Sink::from_subscriber(Arc::new(Greedy)), &materializer)
    .expect("materialized");

  let map_async_unordered =
    MapAsyncUnorderedStage::new(1, |_: i32| Ok(ready(Err::<i32, _>(StreamError::from_message("mau-boom"))))).unwrap();
  Source::single(1)
    .via_stage(map_async_unordered)
    .with_attributes(resume.clone())
    .run_with(&Sink::from_subscriber(Arc::new(Greedy)), &materializer)
    .expect("materialized");

  let map_async_partitioned = MapAsyncPartitionedStage::new(
    1,
    PartitionOrder::Ordered,
    |v: &i32| Ok(*v),
    |_: i32, _: i32| Ok(ready(Err::<Option<i32>, _>(StreamError::from_message("map-boom")))),
  )
  .unwrap();
  Source::single(1)
    .via_stage(map_async_partitioned)
    .with_attributes(resume)
    .run_with(&Sink::from_subscriber(Arc::new(Greedy)), &materializer)
    .expect("materialized");

  let logs = probe.wait_for(3);
  assert_eq!(logs.len(), 3, "expected 3 resumed-failure logs, got {logs:?}");
  for log in &logs {
    assert_eq!(log.level, LogLevel::Warning, "expected Warning default level, got {log:?}");
  }
}
