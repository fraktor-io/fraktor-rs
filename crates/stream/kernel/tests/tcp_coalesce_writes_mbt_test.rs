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

//! Replay TCP write probes against the interpreter, one mailbox delivery at a time.

mod support {
  mod test_time;

  pub(super) use test_time::TestTime;
}

use std::{
  cell::RefCell,
  rc::Rc,
  sync::{mpsc, Arc, Mutex},
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  bytes::byte_string::ByteString,
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::GraphFlow,
  interpreter::{Connection, GraphInterpreter},
  io::tcp::{TcpConnectionHandle, TcpConnectionStage},
  materializer::SystemMaterializer,
  operators::FlowStage,
  shape::OutletId,
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  traversal::Keep,
};
use fraktor_stream_port::{
  tcp::{TcpCloseCommand, TcpConnectionEvent, TcpConnectionPort},
  PortIoError,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::{Deserialize, Serialize};
use serde_json::to_value;
use support::TestTime;

const OUT: OutletId = OutletId::new(0);
const SPEC: &str = "specs/interface/tcp_coalesce_writes_contract.qnt";

#[derive(Default)]
struct Record {
  writes: Vec<Vec<u8>>,
  closes: Vec<TcpCloseCommand>,
  event: Option<TcpConnectionEvent>,
  acknowledged: usize,
}

struct RecordingTcpPort {
  record: Arc<Mutex<Record>>,
  notify: Option<mpsc::Sender<thread::ThreadId>>,
}

impl TcpConnectionPort for RecordingTcpPort {
  fn write(&mut self, bytes: Vec<u8>) -> Result<(), PortIoError> {
    let mut record = self.record.lock().unwrap();
    assert_eq!(record.writes.len(), record.acknowledged, "one write at a time");
    record.writes.push(bytes);
    if let Some(sender) = &self.notify {
      sender.send(thread::current().id()).unwrap();
    }
    Ok(())
  }

  fn close(&mut self, command: TcpCloseCommand) {
    self.record.lock().unwrap().closes.push(command);
  }

  fn resume_reading(&mut self) {}

  fn poll_event(&mut self) -> Option<TcpConnectionEvent> {
    let mut record = self.record.lock().unwrap();
    let event = record.event.take()?;
    if matches!(event, TcpConnectionEvent::WriteAck) {
      record.acknowledged += 1;
    }
    Some(event)
  }
}

struct Endpoint;

impl OutHandler for Endpoint {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl InHandler for Endpoint {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    panic!("no inbound traffic")
  }
}

#[derive(Debug, PartialEq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum ClosePhase {
  Open,
  ClosePending,
  Closed,
}

#[derive(Debug, PartialEq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum WritePhase {
  Idle,
  Delaying,
  Writing,
}

#[derive(Debug, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  buffered: usize,
  in_flight: usize,
  bytes_written: usize,
  bytes_pushed: usize,
  close_phase: ClosePhase,
  phase: WritePhase,
}

struct Harness {
  graph: GraphInterpreter,
  handle: TcpConnectionHandle,
  record: Arc<Mutex<Record>>,
  sent: Vec<u8>,
  finished: bool,
}

impl Harness {
  fn new(stage: TcpConnectionStage) -> Self {
    let attrs = Attributes::none();
    let env = MaterializationEnv::empty();
    let (logic, handle) = stage.create_logic_and_materialized_value(0, 1, &CreateContext::new(&attrs, &env)).unwrap();
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(Endpoint));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_in_handler(0, Box::new(Endpoint));
    let mut graph = GraphInterpreter::new(
      vec![source, logic, sink],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    graph.init();
    graph.execute(100);
    let record = Arc::new(Mutex::new(Record::default()));
    handle.connect(Box::new(RecordingTcpPort { record: record.clone(), notify: None }));
    assert_eq!(graph.run_async_inputs(1, 100), 1);
    Self { graph, handle, record, sent: Vec::new(), finished: false }
  }

  fn push(&mut self) {
    let byte = u8::try_from(self.sent.len()).unwrap();
    self.sent.push(byte);
    self.graph.with_stage_context(0, |cx| cx.push(OUT, ByteString::from(vec![byte])).unwrap()).unwrap();
    self.graph.execute(100);
  }

  fn deliver(&mut self) {
    assert_eq!(self.graph.run_async_inputs(1, 100), 1);
  }

  fn observe(&self) -> Observation {
    let record = self.record.lock().unwrap();
    let wire: Vec<_> = record.writes.concat();
    assert!(self.sent.starts_with(&wire));
    let bytes_written: usize = record.writes[..record.acknowledged].iter().map(Vec::len).sum();
    let in_flight = wire.len() - bytes_written;
    let phase = match (self.graph.async_inputs().len(), in_flight) {
      | (0, 0) => WritePhase::Idle,
      | (1, 0) => WritePhase::Delaying,
      | (0, _) => WritePhase::Writing,
      | other => panic!("unexpected probes and unacknowledged bytes: {other:?}"),
    };
    let close_phase = match record.closes.as_slice() {
      | [] if self.finished => ClosePhase::ClosePending,
      | [] => ClosePhase::Open,
      | [TcpCloseCommand::ConfirmedClose] => ClosePhase::Closed,
      | other => panic!("unexpected close commands: {other:?}"),
    };
    Observation {
      buffered: self.sent.len() - wire.len(),
      in_flight,
      bytes_written,
      bytes_pushed: self.sent.len(),
      close_phase,
      phase,
    }
  }
}

#[derive(Default, Debug)]
struct Progress {
  steps: usize,
  action: String,
  difference: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(transparent)]
struct Compared {
  state: Observation,
  #[serde(skip)]
  progress: Option<Rc<RefCell<Progress>>>,
}

impl PartialEq for Compared {
  fn eq(&self, actual: &Self) -> bool {
    if self.state == actual.state {
      return true;
    }
    let expected = to_value(&self.state).unwrap();
    let observed = to_value(&actual.state).unwrap();
    let (field, want) = expected.as_object().unwrap().iter().find(|(key, value)| observed[*key] != **value).unwrap();
    let mut progress = actual.progress.as_ref().expect("implementation state").borrow_mut();
    let message =
      format!("step {} {}.{field}: expected {want}, got {}", progress.steps - 1, progress.action, observed[field]);
    progress.difference.get_or_insert(message);
    false
  }
}

struct TcpDriver {
  harness: Option<Harness>,
  progress: Rc<RefCell<Progress>>,
}

impl ReplayDriver for TcpDriver {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let mut progress = self.progress.borrow_mut();
    progress.steps += 1;
    progress.action = step.action_taken().to_owned();
    if step.action_taken() == "Init" {
      let rounds = u32::deserialize(step.nondet_pick("rounds").expect("initial budget").clone())?;
      let stage = TcpConnectionStage::outbound().with_write_buffer_size(3).with_coalesce_writes(rounds);
      self.harness = Some(Harness::new(stage));
      return Ok(());
    }
    let h = self.harness.as_mut().unwrap();
    match step.action_taken() {
      | "PushByte" => h.push(),
      | "WriteDelayAck" => h.deliver(),
      | "WriteAck" => {
        h.record.lock().unwrap().event = Some(TcpConnectionEvent::WriteAck);
        h.handle.poll_events();
        h.deliver();
      },
      | "UpstreamFinish" => {
        h.finished = true;
        h.graph.with_stage_context(0, |cx| cx.complete(OUT)).unwrap();
        h.graph.execute(100);
      },
      | action => panic!("unknown action {action}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Compared> {
    Ok(Compared { state: self.harness.as_ref().unwrap().observe(), progress: Some(self.progress.clone()) })
  }
}

impl State<TcpDriver> for Compared {
  fn from_driver(driver: &TcpDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for TcpDriver {
  type State = Compared;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

fn replay(run: &str) -> Result<usize, String> {
  let config = TestRunner {
    test_name: run.into(),
    gen_config: TestConfig {
      spec: SPEC.into(),
      main: None,
      test: run.into(),
      max_samples: Some(1),
      seed: "0x739".into(),
    },
  };
  let progress = Rc::new(RefCell::new(Progress::default()));
  let driver = TcpDriver { harness: None, progress: progress.clone() };
  let result = match ReplayMode::from_env().unwrap() {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  };
  let mut report = progress.borrow_mut();
  match (result, report.difference.take()) {
    | (Ok(()), None) => Ok(report.steps),
    | (Err(_), Some(difference)) => Err(difference),
    | (status, difference) => panic!("{run}: replay status {status:?}, difference {difference:?}"),
  }
}

#[test]
#[ignore = "MBT replay: requires Quint or the trace cache"]
fn tcp_coalesce_writes_replays_all_runs() {
  for (run, states) in [
    ("coalesceConsecutiveWritesTest", 6),
    ("idleFlushAfterOneRoundTest", 4),
    ("thresholdFlushDuringDelayTest", 6),
    ("maxRoundsFlushTest", 5),
    ("disabledFlushesImmediatelyTest", 5),
    ("upstreamFinishDuringDelayDrainsBeforeCloseTest", 5),
    ("writeAckRearmsDelayTest", 7),
  ] {
    assert_eq!(replay(run), Ok(states), "{run}");
  }
}

#[test]
#[ignore = "MBT negative controls: requires Quint or the trace cache"]
fn tcp_coalesce_writes_rejects_mutants() {
  for (run, difference) in [
    ("mutantSkipIdleFlushTest", "step 2 WriteDelayAck.buffered: expected 1, got 0"),
    ("mutantIgnoreCountdownLimitTest", "step 3 WriteDelayAck.buffered: expected 2, got 0"),
    (
      "mutantCloseDuringDelayTest",
      r#"step 2 UpstreamFinish.closePhase: expected {"tag":"Closed"}, got {"tag":"ClosePending"}"#,
    ),
  ] {
    assert_eq!(replay(run), Err(difference.to_owned()), "{run}");
  }
}

#[test]
fn default_coalesces_consecutive_pushes() {
  let stage = TcpConnectionStage::outbound();
  assert_eq!(stage.coalesce_writes(), 10);
  let mut h = Harness::new(stage);
  h.push();
  h.push();
  assert!(h.record.lock().unwrap().writes.is_empty());
  h.deliver();
  assert!(h.record.lock().unwrap().writes.is_empty());
  h.deliver();
  assert_eq!(h.record.lock().unwrap().writes, [vec![0, 1]]);
}

#[test]
fn dispatcher_flushes_a_finished_source_without_manual_turns() {
  let boundary = Arc::new(ChannelBoundary::new());
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, boundary.default_dispatcher_executor_factory().unwrap(), Throughput::new(5))
    .with_executor(
      INTERNAL_DISPATCHER_ID,
      boundary.internal_dispatcher_executor_factory().unwrap(),
      Throughput::new(5),
    );
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let system = ActorSystem::with_setup("TcpCoalesce", boundary, setup);
  let mat = SystemMaterializer::get(&system);
  let flow = Flow::from_graph(GraphFlow::from_flow_stage(TcpConnectionStage::outbound()));
  let handle = Source::from_vec(vec![ByteString::from(vec![1]), ByteString::from(vec![2])])
    .via_mat(flow, Keep::right)
    .to_mat(Sink::ignore(), Keep::left)
    .run(mat.materializer())
    .unwrap();
  let record = Arc::new(Mutex::new(Record::default()));
  let (sender, receiver) = mpsc::channel();
  handle.connect(Box::new(RecordingTcpPort { record: record.clone(), notify: Some(sender) }));
  let writer = receiver.recv_timeout(TestTime::dilated(Duration::from_secs(5))).unwrap();
  assert_ne!(writer, thread::current().id());
  assert_eq!(record.lock().unwrap().writes, [vec![1, 2]]);
  system.terminate();
}

#[test]
fn two_round_budget_expires_while_bytes_keep_arriving_below_capacity() {
  let mut h = Harness::new(TcpConnectionStage::outbound().with_coalesce_writes(2));
  h.push();
  h.push();
  h.deliver();
  h.push();
  assert_eq!(h.observe().phase, WritePhase::Delaying);
  h.deliver();
  assert_eq!(h.record.lock().unwrap().writes, [vec![0, 1, 2]]);
  assert_eq!(h.observe().phase, WritePhase::Writing);
}

#[test]
fn upstream_failure_discards_a_queued_probe_and_aborts_once() {
  let mut h = Harness::new(TcpConnectionStage::outbound());
  h.push();
  assert_eq!(h.observe().phase, WritePhase::Delaying);
  h.graph.with_stage_context(0, |cx| cx.fail(OUT, StreamError::from_message("upstream failed"))).unwrap();
  h.graph.execute(100);
  assert_eq!(h.graph.run_async_inputs(1, 100), 0);
  h.graph.finish();
  let record = h.record.lock().unwrap();
  assert!(record.writes.is_empty());
  assert_eq!(record.closes, [TcpCloseCommand::Abort]);
}

#[test]
fn terminal_transport_events_discard_a_queued_probe() {
  for event in [TcpConnectionEvent::Closed, TcpConnectionEvent::ConfirmedClosed, TcpConnectionEvent::Aborted] {
    let mut h = Harness::new(TcpConnectionStage::outbound());
    h.record.lock().unwrap().event = Some(event);
    h.handle.poll_events();
    h.push();
    assert_eq!(h.graph.async_inputs().len(), 2);
    h.deliver();
    assert_eq!(h.graph.run_async_inputs(1, 100), 0);
    h.graph.finish();
    let record = h.record.lock().unwrap();
    assert!(record.writes.is_empty());
    assert!(record.closes.is_empty());
  }
}
