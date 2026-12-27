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

//! Follow-up regression and end-to-end tests for `ActorGraphInterpreter` driver (#374).

extern crate fraktor_actor;

mod support {
  mod idle_scheduler;
  mod stream_mbt;
  mod test_time;

  pub(super) use idle_scheduler::IdleScheduler;
  pub(super) use stream_mbt::{load, mismatch, Mismatch, Row};
  pub(super) use test_time::TestTime;
}

use std::{
  io::{Read, Write},
  net::{Shutdown, SocketAddr, TcpListener, TcpStream},
  sync::{
    atomic::{AtomicUsize, Ordering::SeqCst},
    mpsc, Arc,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
  message::Envelope,
};
use fraktor_actor_port::Clock;
use fraktor_stream_kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry, TimerKey},
  kernel::{
    attributes::Attributes,
    boundary::{ActorOutputBoundary, Publisher, Subscriber, Subscription},
    error::{SpecViolationError, StreamError},
    fusing::GraphInterpreterShell,
    graph_ops::{GraphDsl, GraphStage},
    interpreter::{Connection, GraphInterpreter},
    materializer::StreamMaterializer,
    shape::InletId,
    stage::{CancellationStrategy, CreateContext, InHandler, OutHandler, StageContext, StageLogic},
    stage_actor::StreamSupervisor,
    traversal::NotUsed,
  },
};
use serde::Deserialize;
use support::{load, mismatch, IdleScheduler, Mismatch, Row, TestTime};

const WAIT: Duration = Duration::from_secs(3);
const IN0: InletId = InletId::new(0);

fn wait_until(cond: impl Fn() -> bool, msg: &str) {
  let deadline = Instant::now() + TestTime::dilated(WAIT);
  while !cond() && Instant::now() < deadline {
    thread::sleep(TestTime::dilated(Duration::from_millis(2)));
  }
  assert!(cond(), "{msg}");
}

fn start_pooled(name: &str) -> (ActorSystem, StreamSupervisor) {
  let boundary = Arc::new(ChannelBoundary::new());
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, boundary.default_dispatcher_executor_factory().unwrap(), Throughput::new(5))
    .with_executor(
      INTERNAL_DISPATCHER_ID,
      boundary.internal_dispatcher_executor_factory().unwrap(),
      Throughput::new(5),
    );
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let system = ActorSystem::with_setup(name, boundary, setup);
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  (system, supervisor)
}

struct ZeroRequestSubscriber {
  errors: Arc<AtomicUsize>,
}

impl Subscriber<i32> for ZeroRequestSubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.request(0)
  }

  fn on_next(&self, _: i32) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, err: StreamError) -> Result<(), StreamError> {
    if err.downcast_ref::<SpecViolationError>().is_some() {
      self.errors.fetch_add(1, SeqCst);
    }
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

struct PassiveSubscriber {
  completed: Arc<AtomicUsize>,
}

impl Subscriber<i32> for PassiveSubscriber {
  fn on_subscribe(&self, _: Arc<dyn Subscription>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_next(&self, _: i32) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, _: StreamError) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.completed.fetch_add(1, SeqCst);
    Ok(())
  }
}

#[test]
fn set_signal_hooks_delivers_recorded_cancellation_after_invalid_zero_request_in_on_subscribe() {
  let boundary = ActorOutputBoundary::<i32>::new();
  let spec_errors = Arc::new(AtomicUsize::new(0));
  boundary.subscribe(Arc::new(ZeroRequestSubscriber { errors: spec_errors.clone() })).expect("subscribe");
  assert_eq!(spec_errors.load(SeqCst), 1, "invalid 0 request must fail downstream");
  assert!(boundary.is_downstream_cancelled(), "invalid 0 request must record downstream cancellation");

  let demand_calls = Arc::new(AtomicUsize::new(0));
  let cancel_calls = Arc::new(AtomicUsize::new(0));
  let d = demand_calls.clone();
  let c = cancel_calls.clone();
  boundary
    .set_signal_hooks(Arc::new(move |_| _ = d.fetch_add(1, SeqCst)), Arc::new(move || _ = c.fetch_add(1, SeqCst)));
  assert_eq!(demand_calls.load(SeqCst), 0, "no demand hook after invalid request");
  assert_eq!(cancel_calls.load(SeqCst), 1, "late set_signal_hooks must deliver recorded cancellation");

  // Ordinary upstream completion must not trigger cancel_probe on late registration.
  let normal = ActorOutputBoundary::<i32>::new();
  let completed = Arc::new(AtomicUsize::new(0));
  normal.subscribe(Arc::new(PassiveSubscriber { completed: completed.clone() })).expect("subscribe");
  normal.complete_upstream();
  assert_eq!(completed.load(SeqCst), 1);

  let normal_cancel_calls = Arc::new(AtomicUsize::new(0));
  let nc = normal_cancel_calls.clone();
  normal.set_signal_hooks(Arc::new(|_| {}), Arc::new(move || _ = nc.fetch_add(1, SeqCst)));
  assert_eq!(normal_cancel_calls.load(SeqCst), 0, "ordinary completion must not invoke cancel hook");
}

struct Clockless(ChannelBoundary);
impl ShardBoundary for Clockless {
  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }

  fn close(&self) {
    self.0.close();
  }
}

struct FixedClock;
impl Clock for FixedClock {
  fn monotonic(&self) -> Duration {
    Duration::ZERO
  }
}

struct NoopOut;
impl OutHandler for NoopOut {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct DiscardIn;
impl InHandler for DiscardIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.grab::<i32>(IN0).map(drop)
  }
}

fn after_delay_interpreter() -> GraphInterpreter {
  let mut src = StageLogic::new(vec![], vec![0]);
  src.set_out_handler(0, Box::new(NoopOut));
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_in_handler(0, Box::new(DiscardIn));
  sink.set_attributes(&Attributes::cancellation_strategy(CancellationStrategy::after_delay(
    Duration::from_millis(20),
    CancellationStrategy::CompleteStage,
  )));
  sink.set_pre_start(|cx| {
    cx.set_keep_going(true);
    Ok(())
  });
  GraphInterpreter::new(vec![src, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
}

#[test]
fn replacing_supervisor_does_not_retain_inherited_clock() {
  let mut sys_clocked = ActorSystem::new("ClockedSup", Arc::new(ChannelBoundary::new()));
  let sup_clocked = StreamSupervisor::start(&sys_clocked).expect("clocked supervisor");
  assert!(sup_clocked.clock().is_some(), "ChannelBoundary supplies a platform clock");

  let mut sys_clockless =
    ActorSystem::with_setup("ClocklessSup", Arc::new(Clockless(ChannelBoundary::new())), IdleScheduler::setup());
  let sup_clockless = StreamSupervisor::start(&sys_clockless).expect("clockless supervisor");
  assert!(sup_clockless.clock().is_none(), "Clockless boundary supplies no clock");

  // Replacing a clocked supervisor with a clockless one must drop the inherited clock.
  let replaced = StreamMaterializer::defaults().with_supervisor(&sup_clocked).with_supervisor(&sup_clockless);
  assert!(
    replaced.materialize_interpreter(after_delay_interpreter(), None).is_err(),
    "materializer moved onto a clockless supervisor must not retain the prior supervisor's clock"
  );

  // Replacing a clockless supervisor with a clocked one picks up the new supervisor's clock.
  let restored = StreamMaterializer::defaults().with_supervisor(&sup_clockless).with_supervisor(&sup_clocked);
  assert!(
    restored.materialize_interpreter(after_delay_interpreter(), None).is_ok(),
    "materializer moved onto a clocked supervisor must resolve the new supervisor's clock"
  );
  restored.shutdown();

  // Explicit with_clock overrides persist regardless of builder ordering.
  let explicit_before =
    StreamMaterializer::defaults().with_clock(SharedClock::new(Arc::new(FixedClock))).with_supervisor(&sup_clockless);
  assert!(
    explicit_before.materialize_interpreter(after_delay_interpreter(), None).is_ok(),
    "explicit with_clock before with_supervisor must be preserved"
  );
  explicit_before.shutdown();

  let sup_clocked_2 = StreamSupervisor::start(&sys_clocked).expect("second clocked supervisor");
  let sup_clockless_2 = StreamSupervisor::start(&sys_clockless).expect("second clockless supervisor");
  let explicit_after = StreamMaterializer::defaults()
    .with_supervisor(&sup_clocked_2)
    .with_clock(SharedClock::new(Arc::new(FixedClock)))
    .with_supervisor(&sup_clockless_2);
  assert!(
    explicit_after.materialize_interpreter(after_delay_interpreter(), None).is_ok(),
    "explicit with_clock must survive subsequent with_supervisor replacement"
  );
  explicit_after.shutdown();

  sys_clocked.run_until_idle();
  sys_clockless.run_until_idle();
}

struct LoopbackTcpServerStage {
  bound_tx: mpsc::Sender<SocketAddr>,
  received_tx: mpsc::Sender<Vec<u8>>,
  post_stop: Arc<AtomicUsize>,
}

impl GraphStage for LoopbackTcpServerStage {
  type Mat = NotUsed;
  type Shape = ();

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, _: usize) {}

  fn create_logic_and_materialized_value(
    &self,
    _: Vec<usize>,
    _: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(vec![], vec![]);
    let bound_tx = self.bound_tx.clone();
    let on_bound = logic.async_callback(move |_, addr: SocketAddr| {
      let _ = bound_tx.send(addr);
      Ok(())
    });
    let received_tx = self.received_tx.clone();
    let on_done = logic.async_callback(move |cx, result: Result<Vec<u8>, String>| {
      match result {
        | Ok(bytes) => {
          let _ = received_tx.send(bytes);
          cx.complete_stage();
        },
        | Err(msg) => cx.fail_stage(StreamError::from_message(msg)),
      }
      Ok(())
    });
    logic.set_pre_start(move |cx| {
      cx.set_keep_going(true);
      let on_bound = on_bound.clone();
      thread::spawn(move || {
        let outcome = (|| -> Result<Vec<u8>, String> {
          let listener = TcpListener::bind("127.0.0.1:0").map_err(|e| format!("bind failed: {e}"))?;
          let addr = listener.local_addr().map_err(|e| format!("local_addr failed: {e}"))?;
          on_bound.invoke(addr);
          let (mut stream, _) = listener.accept().map_err(|e| format!("accept failed: {e}"))?;
          let timeout = Some(TestTime::dilated(WAIT));
          stream.set_read_timeout(timeout).map_err(|e| format!("set_read_timeout: {e}"))?;
          stream.set_write_timeout(timeout).map_err(|e| format!("set_write_timeout: {e}"))?;
          let mut buf = Vec::new();
          stream.read_to_end(&mut buf).map_err(|e| format!("read failed: {e}"))?;
          stream.write_all(&buf).map_err(|e| format!("write failed: {e}"))?;
          let _ = stream.shutdown(Shutdown::Write);
          Ok(buf)
        })();
        on_done.invoke(outcome);
      });
      Ok(())
    });
    let post_stop = self.post_stop.clone();
    logic.set_post_stop(move || _ = post_stop.fetch_add(1, SeqCst));
    Ok((logic, NotUsed))
  }
}

struct LoopbackTcpClientStage {
  addr: SocketAddr,
  payload: Vec<u8>,
  echo_tx: mpsc::Sender<Vec<u8>>,
  post_stop: Arc<AtomicUsize>,
}

impl GraphStage for LoopbackTcpClientStage {
  type Mat = NotUsed;
  type Shape = ();

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, _: usize) {}

  fn create_logic_and_materialized_value(
    &self,
    _: Vec<usize>,
    _: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(vec![], vec![]);
    let echo_tx = self.echo_tx.clone();
    let on_echo = logic.async_callback(move |cx, result: Result<Vec<u8>, String>| {
      match result {
        | Ok(bytes) => {
          let _ = echo_tx.send(bytes);
          cx.complete_stage();
        },
        | Err(msg) => cx.fail_stage(StreamError::from_message(msg)),
      }
      Ok(())
    });
    let addr = self.addr;
    let payload = self.payload.clone();
    logic.set_pre_start(move |cx| {
      cx.set_keep_going(true);
      let on_echo = on_echo.clone();
      let payload = payload.clone();
      thread::spawn(move || {
        let outcome = (|| -> Result<Vec<u8>, String> {
          let mut stream =
            TcpStream::connect_timeout(&addr, TestTime::dilated(WAIT)).map_err(|e| format!("connect failed: {e}"))?;
          let timeout = Some(TestTime::dilated(WAIT));
          stream.set_read_timeout(timeout).map_err(|e| format!("set_read_timeout: {e}"))?;
          stream.set_write_timeout(timeout).map_err(|e| format!("set_write_timeout: {e}"))?;
          stream.write_all(&payload).map_err(|e| format!("write failed: {e}"))?;
          stream.shutdown(Shutdown::Write).map_err(|e| format!("shutdown write failed: {e}"))?;
          let mut echoed = Vec::new();
          stream.read_to_end(&mut echoed).map_err(|e| format!("read echo failed: {e}"))?;
          Ok(echoed)
        })();
        on_echo.invoke(outcome);
      });
      Ok(())
    });
    let post_stop = self.post_stop.clone();
    logic.set_post_stop(move || _ = post_stop.fetch_add(1, SeqCst));
    Ok((logic, NotUsed))
  }
}

#[test]
fn hosted_materializer_drives_loopback_tcp_bind_and_connect_to_completion_without_tick() {
  let (_sys, sup) = start_pooled("RuntimeTcpHosted");
  let mat = StreamMaterializer::defaults().with_supervisor(&sup);

  let (bound_tx, bound_rx) = mpsc::channel();
  let (server_rx_tx, server_rx_rx) = mpsc::channel();
  let server_post_stop = Arc::new(AtomicUsize::new(0));
  let mut server_dsl = GraphDsl::new();
  server_dsl.add(LoopbackTcpServerStage { bound_tx, received_tx: server_rx_tx, post_stop: server_post_stop.clone() });
  mat.materialize_graph(&server_dsl.build_closed().expect("server graph")).expect("materialize server");

  let bound_addr = bound_rx.recv_timeout(TestTime::dilated(WAIT)).expect("server must bind without tick()");

  let payload = b"ping-from-hosted-driver".to_vec();
  let (echo_tx, echo_rx) = mpsc::channel();
  let client_post_stop = Arc::new(AtomicUsize::new(0));
  let mut client_dsl = GraphDsl::new();
  client_dsl.add(LoopbackTcpClientStage {
    addr: bound_addr,
    payload: payload.clone(),
    echo_tx,
    post_stop: client_post_stop.clone(),
  });
  mat.materialize_graph(&client_dsl.build_closed().expect("client graph")).expect("materialize client");

  let server_received = server_rx_rx.recv_timeout(TestTime::dilated(WAIT)).expect("server must receive payload");
  let client_echoed = echo_rx.recv_timeout(TestTime::dilated(WAIT)).expect("client must receive echo");
  assert_eq!(server_received, payload);
  assert_eq!(client_echoed, payload);

  wait_until(|| server_post_stop.load(SeqCst) == 1, "server stage must run post_stop");
  wait_until(|| client_post_stop.load(SeqCst) == 1, "client stage must run post_stop");
  wait_until(|| mat.retained_count() == 0, "completed TCP islands must release retention");
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum LifecycleAction {
  Init,
  RequestZeroOnSubscribe,
  InstallHooks,
  #[serde(rename = "postStop(false)")]
  Complete,
  #[serde(rename = "postStop(true)")]
  Abort,
  Shutdown,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct LifecycleState {
  cancelled: bool,
  errors: usize,
  notifications: usize,
  queued: usize,
  aborted: bool,
  stopped: bool,
}

fn replay_lifecycle(
  rows: &[Row<LifecycleAction, LifecycleState>],
) -> Option<Mismatch<LifecycleAction, LifecycleState>> {
  let boundary = ActorOutputBoundary::<i32>::new();
  let errors = Arc::new(AtomicUsize::new(0));
  let notifications = Arc::new(AtomicUsize::new(0));
  let timers = StageTimerRegistry::new(SharedClock::new(Arc::new(ManualClock::new(Duration::ZERO))));
  let mut stage = StageLogic::new(vec![], vec![]);
  stage.set_pre_start(|cx| {
    cx.set_keep_going(true);
    Ok(())
  });
  let registry = timers.clone();
  let (tx, rx) = mpsc::channel();
  stage.set_post_stop(move || {
    registry.stage_timers(0).schedule_once(TimerKey::new(2), Duration::from_millis(10));
    tx.send(registry.queued()).unwrap();
  });
  let mut shell = GraphInterpreterShell::with_interpreter(1, "timer", GraphInterpreter::new(vec![stage], vec![]))
    .with_timers(timers.clone());
  mismatch(rows, |action| {
    match action {
      | LifecycleAction::Init => shell.init(),
      | LifecycleAction::RequestZeroOnSubscribe => {
        boundary.subscribe(Arc::new(ZeroRequestSubscriber { errors: errors.clone() })).expect("subscribe")
      },
      | LifecycleAction::InstallHooks => {
        let calls = notifications.clone();
        boundary
          .set_signal_hooks(Arc::new(|_| panic!("invalid demand")), Arc::new(move || _ = calls.fetch_add(1, SeqCst)));
      },
      | LifecycleAction::Complete => shell.complete(),
      | LifecycleAction::Abort => shell.try_abort(StreamError::from_message("abort")),
      | LifecycleAction::Shutdown => {},
    }
    // The hook and the cleanup execute synchronously in a single shell call.
    let inside_hook = matches!(action, LifecycleAction::Complete | LifecycleAction::Abort);
    LifecycleState {
      cancelled: boundary.is_downstream_cancelled(),
      errors: errors.load(SeqCst),
      notifications: notifications.load(SeqCst),
      queued: if inside_hook { rx.try_recv().expect("post_stop snapshot") } else { timers.queued() },
      aborted: shell.aborted_with().is_some(),
      stopped: !inside_hook && shell.is_completed(),
    }
  })
}

#[test]
fn driver_lifecycle_replays_boundary_and_shell_callbacks() {
  let runs = load(include_str!("driver_lifecycle_traces.json"));
  let results = ["lateCancelTest", "completeTimerTest", "abortTimerTest"].map(|name| replay_lifecycle(&runs[name]));
  assert_eq!(results, [None, None, None]);
}

#[test]
fn driver_lifecycle_detects_skipped_terminal_cancel_at_installation() {
  let runs = load(include_str!("driver_lifecycle_skip_terminal_cancel_traces.json"));
  let diff = replay_lifecycle(&runs["lateCancelTest"]).expect("old guard must lose cancellation");
  assert_eq!((diff.step, diff.action), (2, LifecycleAction::InstallHooks));
  assert_eq!((diff.actual.notifications, diff.expected.notifications), (1, 0));
}

#[test]
fn driver_lifecycle_detects_early_timer_cleanup_at_shutdown() {
  let runs = load(include_str!("driver_lifecycle_clear_before_stop_traces.json"));
  for name in ["completeTimerTest", "abortTimerTest"] {
    let diff = replay_lifecycle(&runs[name]).expect("old cleanup order must leak a timer");
    assert_eq!((diff.step, diff.action), (2, LifecycleAction::Shutdown));
    assert_eq!((diff.actual.queued, diff.expected.queued), (0, 1));
  }
}
