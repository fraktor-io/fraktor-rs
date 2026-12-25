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

//! 1:1 real-path MBT replay of `actor_graph_interpreter_driver.qnt` and end-to-end
//! auto-progress tests for `ActorGraphInterpreter` hosted via `StreamMaterializer` (#122).

extern crate fraktor_actor;

mod support {
  mod stream_mbt;
  mod test_time;
  pub(super) use stream_mbt::{load, mismatch};
  pub(super) use test_time::TestTime;
}

use std::{
  collections::VecDeque,
  future::Future,
  mem,
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst},
    mpsc, Arc, Mutex,
  },
  task::{Context, Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError, Actor,
    ActorContext, PoisonPill, Props,
  },
  dispatch::{
    DispatcherConfig, DispatcherKind, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
  },
  executor::ShardBoundary,
  message::{Envelope, Message},
};
use fraktor_actor_port::{Clock, DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable};
use fraktor_stream_kernel::{
  async_time::{SharedClock, StageTimerRegistry, TimerHandler, TimerKey},
  kernel::{
    attributes::{Attributes, DispatcherAttribute, SyncProcessingLimitAttribute},
    boundary::{ActorOutputBoundary, Publisher, Subscriber, Subscription},
    error::{AbruptTerminationError, StreamError},
    fusing::{ActorGraphInterpreter, GraphInterpreterShell},
    graph_ops::{ClosedGraph, GraphDsl, GraphFragment, GraphStage},
    interpreter::{Connection, ConnectionSnapshotState, GraphInterpreter},
    materializer::{InterpreterSnapshot, MaterializerState, StreamMaterializer, StreamSnapshot},
    shape::{InletId, OutletId},
    stage::{
      callback::AsyncCallback, CancellationStrategy, CreateContext, InHandler, MaterializationEnv, OutHandler,
      StageContext, StageLogic,
    },
    stage_actor::StreamSupervisor,
    supervision::SupervisionDecider,
    traversal::NotUsed,
  },
};
use serde::Deserialize;
use support::{load, mismatch, TestTime};

const TIMER_KEY: TimerKey = TimerKey::new(1);
const TIMER_DELAY: Duration = Duration::from_millis(20);
/// A timer scheduled before the driver starts: far enough that the real scheduler never ticks it.
const SEEDED_TIMER_DELAY: Duration = Duration::from_secs(3600);
const WAIT: Duration = Duration::from_secs(3);
const IN0: InletId = InletId::new(0);
const OUT0: OutletId = OutletId::new(0);

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum Action {
  Init,
  EnqueueShortCircuit,
  StartDriver,
  StartAfterDelay,
  DelayElapsed,
  MissingClock,
  OwnershipRefused,
  EnqueueAsyncInput,
  DeliverAsyncWake,
  ScheduleStageTimer,
  ClockAdvanceDue,
  DeliverTimerTick,
  BoundaryRequest,
  BoundaryCancel,
  HandleResume,
  CompleteGraph,
  AbortDriver,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct State {
  driver_state: String,
  async_pending: usize,
  wake_scheduled: bool,
  timer_armed: bool,
  timer_due: bool,
  boundary_demand: usize,
  boundary_cancelled: bool,
  current_limit: u32,
  pending_events: usize,
  resume_pending: bool,
  delivered_count: usize,
  timer_fires: usize,
  aborted: bool,
  post_stop_count: usize,
  last_action: String,
  short_circuit: usize,
  resume_fire_timers: bool,
  starved_due_timer: bool,
}

#[derive(Default)]
struct Metrics {
  delivered: AtomicUsize,
  pulls: AtomicUsize,
  timer_fires: AtomicUsize,
  async_ran: AtomicUsize,
  boundary_signals: AtomicUsize,
  queued_events: AtomicUsize,
  ran_events: AtomicUsize,
  pushes: AtomicUsize,
  aborted: AtomicBool,
  post_stop: AtomicUsize,
  cancel_posted: AtomicBool,
  cancel_callbacks: AtomicUsize,
  cancel_events: AtomicUsize,
  cancel_requested: AtomicBool,
  clock_nanos: AtomicU64,
}
impl Clock for Metrics {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.clock_nanos.load(SeqCst))
  }
}

struct TestOut(Option<i32>, Arc<Metrics>);
impl OutHandler for TestOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.1.ran_events.fetch_add(1, SeqCst);
    self.1.pulls.fetch_add(1, SeqCst);
    if let Some(n) = &mut self.0 {
      self.1.queued_events.fetch_add(1, SeqCst);
      cx.push(OUT0, *n).map_err(StreamError::from_protocol)?;
      *n += 1;
    }
    Ok(())
  }
  fn on_downstream_finish(&mut self, _: &mut StageContext<'_>, _: Option<StreamError>) -> Result<(), StreamError> {
    self.1.ran_events.fetch_add(1, SeqCst);
    self.1.cancel_events.fetch_add(1, SeqCst);
    Ok(())
  }
}

struct BoundaryIn(Arc<ActorOutputBoundary<i32>>, Arc<Metrics>);
impl InHandler for BoundaryIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.1.ran_events.fetch_add(1, SeqCst);
    self.1.pushes.fetch_add(1, SeqCst);
    self.0.offer_upstream(cx.grab::<i32>(IN0)?);
    if self.0.remaining_demand() > 0 && !cx.has_been_pulled(IN0) && !cx.is_closed_in(IN0) {
      self.1.queued_events.fetch_add(1, SeqCst);
      cx.pull(IN0).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.complete_upstream();
    Ok(())
  }
}

struct TestTimer(Arc<Metrics>, Option<(mpsc::Sender<i32>, usize)>);
impl TimerHandler for TestTimer {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _: TimerKey) -> Result<(), StreamError> {
    let n = self.0.timer_fires.fetch_add(1, SeqCst) + 1;
    if let Some((tx, rem)) = &mut self.1 {
      let _ = tx.send(n as i32);
      *rem -= 1;
      if *rem == 0 {
        cx.complete_stage();
      }
    }
    Ok(())
  }
}

struct PushTimer(Arc<Metrics>);
impl TimerHandler for PushTimer {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _: TimerKey) -> Result<(), StreamError> {
    self.0.timer_fires.fetch_add(1, SeqCst);
    if cx.is_available_out(OUT0) {
      self.0.queued_events.fetch_add(1, SeqCst);
      cx.push(OUT0, 99).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}

struct ProbeSub(mpsc::Sender<Arc<dyn Subscription>>, Arc<Metrics>, mpsc::Sender<Result<i32, StreamError>>);
impl Subscriber<i32> for ProbeSub {
  fn on_subscribe(&self, s: Arc<dyn Subscription>) {
    let _ = self.0.send(s);
  }
  fn on_next(&self, e: i32) {
    self.1.delivered.fetch_add(1, SeqCst);
    let _ = self.2.send(Ok(e));
  }
  fn on_error(&self, err: StreamError) {
    self.1.aborted.fetch_or(err.downcast_ref::<AbruptTerminationError>().is_some(), SeqCst);
    let _ = self.2.send(Err(err));
  }
  fn on_complete(&self) {}
}

type Sub = Arc<dyn Subscription>;
type Cb = AsyncCallback<Option<i32>>;
type Wired = (GraphInterpreter, Cb, Sub, mpsc::Receiver<Result<i32, StreamError>>);
type Live = (ActorSystem, StreamMaterializer, ActorRef, StageTimerRegistry, Cb, Sub);

// StageLogic has a single post-stop slot. Pair attach with the same release as install.
fn count_stop(logic: &mut StageLogic, reg: Option<&StageTimerRegistry>, m: Arc<Metrics>) {
  let timers = reg.map(|r| r.stage_timers(0));
  logic.set_post_stop(move || {
    if let Some(t) = timers {
      t.release();
    }
    m.post_stop.fetch_add(1, SeqCst);
  });
}

fn wire_graph(
  bnd: &Arc<ActorOutputBoundary<i32>>,
  counter: Option<i32>,
  timers: Option<&StageTimerRegistry>,
  m: &Arc<Metrics>,
) -> Wired {
  let (mut src, mut sink) = (StageLogic::new(vec![], vec![0]), StageLogic::new(vec![0], vec![]));
  src.set_out_handler(0, Box::new(TestOut(counter, m.clone())));
  if let Some(reg) = timers {
    reg.attach(0, Box::new(PushTimer(m.clone())));
  }
  count_stop(&mut src, timers, m.clone());
  let m_cb = m.clone();
  let cb = src.async_callback(move |cx, msg: Option<i32>| {
    match msg {
      | Some(v) => {
        m_cb.async_ran.fetch_add(1, SeqCst);
        if cx.is_available_out(OUT0) {
          m_cb.queued_events.fetch_add(1, SeqCst);
          cx.push(OUT0, v).map_err(StreamError::from_protocol)?;
        }
      },
      | None => cx.complete(OUT0),
    }
    Ok(())
  });
  sink.set_in_handler(0, Box::new(BoundaryIn(bnd.clone(), m.clone())));
  let m_sig = m.clone();
  let sig = sink.async_callback(move |cx, req: Option<i64>| {
    m_sig.boundary_signals.fetch_add(1, SeqCst);
    if req.is_none() {
      m_sig.cancel_callbacks.fetch_add(1, SeqCst);
      // The single connection reuses a queued pull or push for cancellation.
      m_sig.queued_events.fetch_max(m_sig.ran_events.load(SeqCst) + 1, SeqCst);
      cx.cancel(IN0, None);
    } else if !cx.has_been_pulled(IN0) && !cx.is_closed_in(IN0) {
      m_sig.queued_events.fetch_add(1, SeqCst);
      cx.pull(IN0).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  });
  let sig2 = sig.clone();
  let posted = m.clone();
  bnd.set_signal_hooks(
    Arc::new(move |n| sig.invoke(Some(n))),
    Arc::new(move || {
      posted.cancel_posted.store(true, SeqCst);
      sig2.invoke(None);
    }),
  );
  let mut gi = GraphInterpreter::new(vec![src, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  gi.attach_output_boundary(bnd);
  let ((stx, srx), (tx, rx)) = (mpsc::channel(), mpsc::channel());
  bnd.subscribe(Arc::new(ProbeSub(stx, m.clone(), tx)));
  (gi, cb, srx.recv().expect("subscribed"), rx)
}

/// The seeded interpreter's short-circuit backlog, budget and `resume_pending` after its last turn.
type Backlog = Arc<Mutex<(usize, u32, bool)>>;

/// Hosts the seeded interpreter and records its backlog through the public accessors after every
/// turn, so the replay compares the production queue rather than a count it derives itself.
struct Observed(ActorGraphInterpreter, Backlog);
impl Observed {
  fn record(&self) {
    *self.1.lock().unwrap() = (self.0.short_circuit_len(), self.0.current_limit(), self.0.is_resume_pending());
  }
}
impl Actor for Observed {
  fn pre_start(&mut self, cx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let started = self.0.pre_start(cx);
    self.record();
    started
  }

  fn receive(&mut self, cx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let received = self.0.receive(cx, message);
    self.record();
    received
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    Actor::post_stop(&mut self.0)
  }
}

/// The interpreter actor's dispatcher in the replay: each queued task is one mailbox run of at
/// most one message, so the replay sees which turns are pending and takes them one at a time.
#[derive(Clone, Default)]
struct StepExecutor(Arc<Mutex<VecDeque<Runnable>>>);
impl StepExecutor {
  fn pending(&self) -> bool {
    !self.0.lock().unwrap().is_empty()
  }

  fn step(&self) -> bool {
    let task = self.0.lock().unwrap().pop_front();
    task.map(Runnable::run).is_some()
  }

  /// Drives `sys` until a run is queued. Other threads take part in that: a guardian starts an
  /// actor in its own run (`ActorCell.scala:712-733`), on the internal dispatcher.
  fn await_run(&self, sys: &mut ActorSystem) {
    let deadline = Instant::now() + TestTime::dilated(WAIT);
    while !self.pending() && Instant::now() < deadline {
      sys.run_until_idle();
      thread::sleep(TestTime::dilated(Duration::from_millis(1)));
    }
    assert!(self.pending(), "a run of the interpreter actor is queued");
  }
}
impl DispatcherExecutor for StepExecutor {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    self.0.lock().unwrap().push_back(task);
    Ok(())
  }

  fn shutdown(&self) {}
}
impl DispatcherExecutorFactory for StepExecutor {
  fn create(&self, _: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

const STEPPED: &str = "stream-test.stepped-dispatcher";

const SYNC_LIMIT: u32 = 2;

struct Harness {
  live: Option<Live>,
  mailbox: StepExecutor,
  bnd: Arc<ActorOutputBoundary<i32>>,
  m: Arc<Metrics>,
  enqueued_async: usize,
  wake_scheduled: bool,
  current_limit: u32,
  resume_pending: bool,
  delayed: Option<(ActorSystem, StreamMaterializer, ActorRef)>,
  short_circuit: usize,
  backlog: Backlog,
  seeded_timer: bool,
  fire_timers: bool,
  starved: bool,
}

impl Harness {
  fn new() -> Self {
    let mailbox = StepExecutor::default();
    Self {
      live: None,
      mailbox,
      bnd: ActorOutputBoundary::new(),
      m: Arc::default(),
      enqueued_async: 0,
      wake_scheduled: false,
      current_limit: SYNC_LIMIT,
      resume_pending: false,
      delayed: None,
      short_circuit: 0,
      backlog: Backlog::default(),
      seeded_timer: false,
      fire_timers: true,
      starved: false,
    }
  }

  fn observed_work(&self) -> usize {
    self.m.async_ran.load(SeqCst)
      + self.m.boundary_signals.load(SeqCst)
      + self.m.timer_fires.load(SeqCst)
      + self.m.ran_events.load(SeqCst)
  }

  fn run(&mut self) {
    if let Some(l) = self.live.as_mut() {
      l.0.run_until_idle();
      while self.mailbox.step() {
        l.0.run_until_idle();
      }
    }
  }

  /// Takes one interpreter turn and charges what it observably ran: callbacks, timer handlers and
  /// stage events (`GraphInterpreterShell::drive_step`).
  fn observed_turn(&mut self, reset_budget: bool) {
    let before = self.observed_work();
    let stepped = self.mailbox.step();
    let spent = (self.observed_work() - before) as u32;
    // Project the hook's notification once. A pending callback alone does not
    // imply a second wake after the mailbox has already delivered the first.
    if stepped {
      let posted = self.m.cancel_posted.swap(false, SeqCst);
      self.wake_scheduled =
        reset_budget && posted && self.m.cancel_callbacks.load(SeqCst) == 0 && self.mailbox.pending();
    }
    if stepped && (reset_budget || !self.resume_pending) {
      self.current_limit = SYNC_LIMIT.saturating_sub(spent);
      self.resume_pending = self.mailbox.pending();
    }
  }

  fn start_after_delay(&mut self) {
    let mut sys = ActorSystem::new("DriverDelayed", Arc::new(ChannelBoundary::new()));
    let sup = StreamSupervisor::start(&sys).expect("supervisor");
    let mat = StreamMaterializer::defaults().with_supervisor(&sup).with_clock(SharedClock::new(self.m.clone()));
    let actor = mat.materialize_interpreter(after_delay_graph(&self.m), None).expect("host delay");
    sys.run_until_idle();
    assert!(self.m.cancel_requested.load(SeqCst), "the hosted sink requested cancellation");
    self.delayed = Some((sys, mat, actor));
  }

  fn elapse_delay(&mut self) {
    let (sys, _, actor) = self.delayed.as_mut().expect("hosted delay");
    let deadline = Instant::now() + TestTime::dilated(WAIT);
    while !actor.is_terminated() && Instant::now() < deadline {
      // The sink cancels during shell init, but the actor reads the clock for the deadline only
      // on its first turn, so keep advancing until any deadline it recorded is due.
      self.m.clock_nanos.fetch_add(TIMER_DELAY.as_nanos() as u64, SeqCst);
      sys.run_until_idle();
      thread::sleep(TestTime::dilated(Duration::from_millis(2)));
    }
  }

  fn clockless_refused(&self) -> bool {
    let sys = ActorSystem::new("DriverNoClock", Arc::new(Clockless(ChannelBoundary::new())));
    let sup = StreamSupervisor::start(&sys).expect("supervisor");
    let mat = StreamMaterializer::defaults().with_supervisor(&sup);
    let refused = mat.materialize_interpreter(after_delay_graph(&self.m), None).is_err();
    assert_eq!(mat.retained_count(), 0);
    refused
  }

  fn apply(&mut self, action: Action) -> State {
    let mut refused = false;
    match action {
      | Action::MissingClock => refused = self.clockless_refused(),
      | Action::OwnershipRefused => refused = stopping_supervisor_refuses_spawn(),
      | Action::StartAfterDelay => self.start_after_delay(),
      | Action::DelayElapsed => self.elapse_delay(),
      | Action::Init => *self = Self::new(),
      | Action::StartDriver => {
        let disp =
          Dispatchers::with_defaults().with_executor(STEPPED, Arc::new(self.mailbox.clone()), Throughput::new(1));
        let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(disp);
        let mut sys = ActorSystem::with_setup("DriverMbt", Arc::new(ChannelBoundary::new()), setup);
        let sup = StreamSupervisor::start(&sys).expect("supervisor");
        let clk = SharedClock::new(self.m.clone());
        let timers = StageTimerRegistry::new(clk.clone());
        let attrs = Attributes::from_attribute(SyncProcessingLimitAttribute::new(SYNC_LIMIT))
          .and(&Attributes::from_attribute(DispatcherAttribute::new(STEPPED)));
        let mat = StreamMaterializer::from_attributes(attrs).with_supervisor(&sup).with_clock(clk);
        let (gi, cb, sub, _) = wire_graph(&self.bnd, None, Some(&timers), &self.m);
        if self.seeded_timer {
          timers.stage_timers(0).schedule_once(TIMER_KEY, SEEDED_TIMER_DELAY);
        }
        if self.short_circuit == 0 {
          let aref = mat.materialize_interpreter(gi.with_chase_limit(0), Some(timers.clone())).expect("materialize");
          self.mailbox.await_run(&mut sys);
          self.live = Some((sys, mat, aref, timers, cb, sub));
          self.run();
        } else {
          let aref = self.spawn_seeded(&mut sys, gi, &timers);
          self.mailbox.await_run(&mut sys);
          self.live = Some((sys, mat, aref, timers, cb, sub));
          self.step_seeded();
          self.observe_backlog();
          self.fire_timers = !self.resume_pending;
        }
      },
      | Action::EnqueueShortCircuit => self.short_circuit += 1,
      | Action::BoundaryRequest | Action::BoundaryCancel => {
        if let Some(l) = &mut self.live {
          if action == Action::BoundaryRequest {
            l.5.request(1);
            self.run();
          } else {
            l.5.cancel();
          }
        }
      },
      | Action::EnqueueAsyncInput | Action::ScheduleStageTimer => {
        if let Some(l) = &mut self.live {
          if action == Action::EnqueueAsyncInput {
            l.4.invoke(Some(42));
            self.enqueued_async += 1;
            self.wake_scheduled = self.mailbox.pending();
          } else {
            l.3.stage_timers(0).schedule_once(TIMER_KEY, TIMER_DELAY);
            self.run();
          }
        } else {
          self.seeded_timer = action == Action::ScheduleStageTimer;
        }
      },
      | Action::DeliverAsyncWake => {
        let was_pending = self.resume_pending;
        self.observed_turn(false);
        if self.resume_pending && !was_pending {
          self.fire_timers = true;
        }
      },
      | Action::HandleResume if self.short_circuit > 0 => {
        let (fire, due) = (self.fire_timers, self.timer_due());
        self.step_seeded();
        self.observe_backlog();
        self.fire_timers = !self.resume_pending || !fire;
        self.starved = fire && due && self.timer_due();
      },
      | Action::HandleResume => {
        let (fire, due) = (self.fire_timers, self.timer_due());
        self.observed_turn(true);
        self.fire_timers = !self.resume_pending || !fire;
        self.starved = fire && due && self.timer_due();
      },
      | Action::ClockAdvanceDue => {
        let now = self.m.clock_nanos.load(SeqCst) as i64;
        let deadline = self.live.as_ref().and_then(|l| l.3.next_deadline()).expect("an armed timer");
        self.m.clock_nanos.fetch_add(deadline.wrapping_sub(now) as u64, SeqCst);
      },
      | Action::DeliverTimerTick => {
        let deadline = Instant::now() + TestTime::dilated(WAIT);
        while !self.mailbox.pending() && Instant::now() < deadline {
          if let Some(l) = self.live.as_mut() {
            l.0.run_until_idle();
          }
          if !self.mailbox.pending() {
            thread::sleep(TestTime::dilated(Duration::from_millis(2)));
          }
        }
        let was_pending = self.resume_pending;
        self.observed_turn(false);
        if self.resume_pending && !was_pending {
          self.fire_timers = false;
        }
      },
      | Action::CompleteGraph | Action::AbortDriver => {
        if let Some(l) = &mut self.live {
          if action == Action::CompleteGraph {
            l.4.invoke(None);
          } else {
            l.1.shutdown();
            if !l.2.is_terminated() {
              self.mailbox.await_run(&mut l.0);
            }
          }
        }
        self.run();
        self.wake_scheduled = false;
        self.resume_pending = false;
        (self.short_circuit, self.fire_timers) = (0, true);
      },
    }
    let name = format!("{action:?}");
    let driver_state = match (&self.live, &self.delayed) {
      | (_, Some((_, _, actor))) if actor.is_terminated() => "Stopped",
      | (_, Some(_)) => "PendingCancel",
      | (Some(l), _) if l.2.is_terminated() => "Stopped",
      | (Some(_), _) => "Running",
      | _ if refused => "Refused",
      | _ => "Created",
    };
    let aborted = self.m.aborted.load(SeqCst);
    let shut_down = matches!(action, Action::CompleteGraph | Action::AbortDriver) && driver_state == "Stopped";
    let cancelled =
      if self.delayed.is_some() { self.m.cancel_events.load(SeqCst) > 0 } else { self.bnd.is_downstream_cancelled() };
    let demand =
      if (driver_state == "Stopped" && aborted) || cancelled { 0 } else { self.bnd.remaining_demand().max(0) };
    let async_pending = if shut_down { 0 } else { self.enqueued_async.saturating_sub(self.m.async_ran.load(SeqCst)) };
    let pending_events =
      if shut_down { 0 } else { self.m.queued_events.load(SeqCst).saturating_sub(self.m.ran_events.load(SeqCst)) };
    State {
      driver_state: String::from(driver_state),
      async_pending,
      wake_scheduled: self.wake_scheduled,
      timer_armed: self.live.as_ref().map_or(self.seeded_timer, |l| l.3.queued() > 0),
      timer_due: self.timer_due(),
      boundary_demand: demand as usize,
      boundary_cancelled: cancelled,
      current_limit: self.current_limit,
      pending_events,
      resume_pending: self.resume_pending,
      delivered_count: self.m.delivered.load(SeqCst),
      timer_fires: self.m.timer_fires.load(SeqCst),
      aborted,
      post_stop_count: self.m.post_stop.load(SeqCst),
      last_action: format!("{}{}", name[..1].to_ascii_lowercase(), &name[1..]),
      short_circuit: self.short_circuit,
      resume_fire_timers: self.fire_timers,
      starved_due_timer: self.starved,
    }
  }

  fn timer_due(&self) -> bool {
    let now = self.m.clock_nanos.load(SeqCst) as i64;
    self.live.as_ref().and_then(|l| l.3.next_deadline()).is_some_and(|d| d.wrapping_sub(now) <= 0)
  }

  fn observe_backlog(&mut self) {
    (self.short_circuit, self.current_limit, self.resume_pending) = *self.backlog.lock().unwrap();
  }

  /// Takes exactly one interpreter turn, so a self-sent `Resume` stays queued for the next one.
  fn step_seeded(&mut self) {
    if let Some(l) = self.live.as_mut() {
      l.0.run_until_idle();
      self.mailbox.step();
      l.0.run_until_idle();
    }
  }

  /// Hosts an interpreter whose short-circuit queue already holds `short_circuit` events beyond
  /// the two its budget drains on enqueue, the backlog a `Resume` turn drains.
  fn spawn_seeded(&self, sys: &mut ActorSystem, gi: GraphInterpreter, timers: &StageTimerRegistry) -> ActorRef {
    let shell = GraphInterpreterShell::with_interpreter(0, "seeded", gi).with_timers(timers.clone());
    let mut actor = ActorGraphInterpreter::new(STEPPED, 2, shell);
    for idx in 0..self.short_circuit {
      let id = (idx + 10) as u64;
      actor.register_shell(GraphInterpreterShell::with_interpreter(id, "seeded-subfused", one_event()));
    }
    let slot = Mutex::new(Some(Observed(actor, self.backlog.clone())));
    let props = Props::new(move || slot.lock().unwrap().take().expect("spawned once")).with_dispatcher(STEPPED);
    sys.actor_of(props)
  }
}

/// Takes the turns an interpreter actor that still runs has left, as the end of its system waits
/// for them and nobody else runs its dispatcher.
impl Drop for Harness {
  fn drop(&mut self) {
    let Some((sys, ..)) = &mut self.live else { return };
    drop(sys.terminate());
    let deadline = Instant::now() + TestTime::dilated(WAIT);
    while !sys.is_terminated() && Instant::now() < deadline {
      sys.run_until_idle();
      if !self.mailbox.step() {
        thread::sleep(TestTime::dilated(Duration::from_millis(1)));
      }
    }
  }
}

/// A shell that costs exactly one interpreter event: the sink cancels when it starts, and the
/// source ends as it handles the cancel.
fn one_event() -> GraphInterpreter {
  struct Ends;
  impl OutHandler for Ends {
    fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
      Ok(())
    }
  }
  let mut src = StageLogic::new(vec![], vec![0]);
  src.set_out_handler(0, Box::new(Ends));
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_in_handler(0, Box::new(Discard));
  sink.set_pre_start(|cx| {
    cx.complete_stage();
    Ok(())
  });
  GraphInterpreter::new(vec![src, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
}

fn start_pooled(name: &str) -> (ActorSystem, StreamSupervisor) {
  let b = Arc::new(ChannelBoundary::new());
  let disp = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, b.default_dispatcher_executor_factory().unwrap(), Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, b.internal_dispatcher_executor_factory().unwrap(), Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(disp);
  let sys = ActorSystem::with_setup(name, b, setup);
  let sup = StreamSupervisor::start(&sys).expect("supervisor");
  (sys, sup)
}

fn wait_until(cond: impl Fn() -> bool, msg: &str) {
  let deadline = Instant::now() + TestTime::dilated(WAIT);
  while !cond() && Instant::now() < deadline {
    thread::sleep(TestTime::dilated(Duration::from_millis(2)));
  }
  assert!(cond(), "{msg}");
}

struct TimedClosed(Arc<Metrics>, mpsc::Sender<i32>, usize);
impl GraphStage for TimedClosed {
  type Shape = ();
  type Mat = NotUsed;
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
    ctx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let reg = ctx.env().timers().ok_or_else(|| StreamError::from_message("missing timers"))?.clone();
    let mut logic = StageLogic::new(vec![], vec![]);
    reg.attach(0, Box::new(TestTimer(self.0.clone(), Some((self.1.clone(), self.2)))));
    let (t, m) = (reg.stage_timers(0), self.0.clone());
    logic.set_pre_start(move |cx| {
      cx.set_keep_going(true);
      t.schedule_with_fixed_delay(TIMER_KEY, TIMER_DELAY, TIMER_DELAY);
      Ok(())
    });
    count_stop(&mut logic, Some(&reg), m);
    Ok((logic, NotUsed))
  }
}

#[test]
fn cancellation_waits_for_earlier_source_work() {
  for (earlier, due) in [(0, false), (1, false), (1, true)] {
    let mailbox = StepExecutor::default();
    let disp = Dispatchers::with_defaults().with_executor(STEPPED, Arc::new(mailbox.clone()), Throughput::new(1));
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(disp);
    let mut sys = ActorSystem::with_setup("CancelOrder", Arc::new(ChannelBoundary::new()), setup);
    let m = Arc::new(Metrics::default());
    let bnd = ActorOutputBoundary::new();
    let timers = StageTimerRegistry::new(SharedClock::new(m.clone()));
    let (gi, cb, sub, _rx) = wire_graph(&bnd, None, Some(&timers), &m);
    let shell =
      GraphInterpreterShell::with_interpreter(0, "cancel", gi.with_chase_limit(0)).with_timers(timers.clone());
    let actor = ActorGraphInterpreter::new(STEPPED, SYNC_LIMIT, shell);
    let backlog = Backlog::default();
    let slot = Mutex::new(Some(Observed(actor, backlog.clone())));
    let props = Props::new(move || slot.lock().unwrap().take().expect("spawned once")).with_dispatcher(STEPPED);
    let driver = sys.actor_of(props);
    mailbox.await_run(&mut sys);
    while mailbox.step() {
      sys.run_until_idle();
    }
    if due {
      timers.stage_timers(0).schedule_once(TIMER_KEY, SEEDED_TIMER_DELAY);
      while mailbox.step() {
        sys.run_until_idle();
      }
    }
    for _ in 0..2 {
      sub.request(1);
      while mailbox.step() {
        sys.run_until_idle();
      }
    }
    for _ in 0..=earlier {
      cb.invoke(Some(42));
    }
    let step = || {
      assert!(mailbox.step());
      let (_, limit, resume) = *backlog.lock().unwrap();
      let sources = m.async_ran.load(SeqCst);
      let pending = m.queued_events.load(SeqCst) - m.ran_events.load(SeqCst);
      let cancels = (m.cancel_callbacks.load(SeqCst), m.cancel_events.load(SeqCst));
      (sources, pending, limit, resume, cancels, m.post_stop.load(SeqCst))
    };
    assert_eq!(step(), (1, 1, 0, true, (0, 0), 0));
    sub.cancel();
    assert!(m.cancel_posted.load(SeqCst));
    assert_eq!(m.pushes.load(SeqCst), 1);
    if due {
      m.clock_nanos.store(SEEDED_TIMER_DELAY.as_nanos() as u64, SeqCst);
      assert_eq!(step(), (1, 0, 0, true, (0, 0), 0), "timer and queued pull");
      assert_eq!(m.timer_fires.load(SeqCst), 1);
      assert_eq!(step(), (1, 0, 0, true, (0, 0), 0), "one wake without budget");
      assert_eq!(m.pushes.load(SeqCst), 1);
      assert_eq!(step(), (2, 1, 0, true, (0, 0), 0), "source pushes and the boundary pulls again");
      assert_eq!(bnd.remaining_demand(), 1);
    } else if earlier == 1 {
      assert_eq!(step(), (2, 0, 0, true, (0, 0), 0), "source callback and queued pull");
      assert_eq!(step(), (2, 0, 0, true, (0, 0), 0), "cancel wake without budget");
    }
    assert_eq!(step(), (1 + earlier, 0, 0, false, (1, 1), 1), "cancel callback and event");
    assert_eq!(m.pushes.load(SeqCst), if due { 2 } else { 1 });
    assert_eq!(m.delivered.load(SeqCst), 1);
    assert!(driver.is_terminated());
  }
}

#[test]
fn cancellation_wake_is_consumed_once_when_a_timer_drains_the_pull() {
  let mut h = Harness::new();
  for action in [
    Action::StartDriver,
    Action::ScheduleStageTimer,
    Action::BoundaryRequest,
    Action::BoundaryRequest,
    Action::EnqueueAsyncInput,
    Action::EnqueueAsyncInput,
    Action::DeliverAsyncWake,
    Action::BoundaryCancel,
    Action::ClockAdvanceDue,
  ] {
    h.apply(action);
  }
  let timer = h.apply(Action::HandleResume);
  assert!(timer.wake_scheduled && timer.resume_pending);
  assert_eq!((timer.timer_fires, timer.async_pending, timer.pending_events, timer.current_limit), (1, 1, 0, 0));
  let wake = h.apply(Action::DeliverAsyncWake);
  assert!(!wake.wake_scheduled && wake.resume_pending);
  assert_eq!((wake.async_pending, wake.current_limit), (1, 0));
  let source = h.apply(Action::HandleResume);
  assert_eq!((source.async_pending, source.pending_events, source.current_limit), (0, 1, 0));
  assert!(source.resume_pending && !source.wake_scheduled);
  assert_eq!(h.m.cancel_callbacks.load(SeqCst), 0);
  let done = h.apply(Action::HandleResume);
  assert_eq!(done.driver_state, "Stopped");
  assert_eq!((done.current_limit, done.pending_events, done.delivered_count, done.post_stop_count), (0, 0, 1, 1));
  assert!(!done.resume_pending && !done.wake_scheduled);
  assert_eq!(h.m.cancel_callbacks.load(SeqCst), 1);
  assert_eq!(h.m.cancel_events.load(SeqCst), 1);
}

#[test]
fn actor_graph_interpreter_driver_rejects_stale_cancelled_pull_mutant() {
  let traces = load::<Action, State>(include_str!("actor_graph_interpreter_driver_stale_cancelled_pull_traces.json"));
  let mut h = Harness::new();
  let diff = mismatch(&traces["cancelQueuedPullTest"], |a| h.apply(a)).expect("mutant must diverge");
  assert_eq!(diff.action, Action::HandleResume);
  assert_eq!((diff.actual.pending_events, diff.expected.pending_events), (0, 1));
  assert_eq!(diff.actual.current_limit, 0);
  assert_eq!(diff.actual.driver_state, "Stopped");
  assert_eq!(diff.actual.post_stop_count, 1);
}

#[test]
fn actor_graph_interpreter_driver_rejects_lost_timer_cancel_wake_mutant() {
  let traces = load::<Action, State>(include_str!("actor_graph_interpreter_driver_lost_timer_cancel_wake_traces.json"));
  let mut h = Harness::new();
  let diff = mismatch(&traces["cancelBehindSourceWithTimerTest"], |a| h.apply(a)).expect("mutant must diverge");
  assert_eq!((diff.step, diff.action), (10, Action::HandleResume));
  assert!(diff.actual.wake_scheduled && !diff.expected.wake_scheduled);
  assert!(diff.actual.resume_pending && diff.expected.resume_pending);
  assert_eq!((diff.actual.current_limit, diff.actual.async_pending, diff.actual.pending_events), (0, 1, 0));
  assert_eq!(h.m.cancel_callbacks.load(SeqCst), 0);
}

#[test]
fn actor_graph_interpreter_driver_rejects_dropped_cancel_mutant() {
  let traces = load::<Action, State>(include_str!("actor_graph_interpreter_driver_dropped_cancel_traces.json"));
  let mut h = Harness::new();
  let diff = mismatch(&traces["cancelBehindSourceTest"], |a| h.apply(a)).expect("mutant must diverge");
  assert_eq!((diff.step, diff.action), (8, Action::HandleResume));
  assert_eq!((diff.actual.resume_pending, diff.expected.resume_pending), (true, false));
  assert_eq!((diff.actual.async_pending, diff.actual.pending_events, diff.actual.current_limit), (0, 0, 0));
  assert_eq!(h.m.cancel_callbacks.load(SeqCst), 0);
  assert_eq!(h.m.cancel_events.load(SeqCst), 0);
  let wake = h.apply(Action::DeliverAsyncWake);
  assert!(wake.resume_pending && h.mailbox.pending());
  assert_eq!(wake.current_limit, 0);
  assert_eq!(h.apply(Action::HandleResume).driver_state, "Stopped");
  assert_eq!(h.m.cancel_callbacks.load(SeqCst), 1);
  assert_eq!(h.m.cancel_events.load(SeqCst), 1);
}

#[test]
fn actor_graph_interpreter_driver_runs_replay() {
  for (run, rows) in load::<Action, State>(include_str!("actor_graph_interpreter_driver_traces.json")) {
    let mut h = Harness::new();
    assert_eq!(mismatch(&rows, |a| h.apply(a)), None, "{run}");
  }
}

#[test]
fn actor_graph_interpreter_driver_rejects_lost_wake_mutant() {
  let traces = load::<Action, State>(include_str!("actor_graph_interpreter_driver_lost_async_wake_traces.json"));
  let mut h = Harness::new();
  let diff = mismatch(&traces["asyncCallbackAutoProgressTest"], |a| h.apply(a)).expect("mutant must diverge");
  assert_eq!(diff.step, 3);
  assert_eq!(diff.action, Action::EnqueueAsyncInput);
  assert!(diff.actual.wake_scheduled && !diff.expected.wake_scheduled);
  assert!(h.mailbox.pending(), "the observed wake is a mailbox run queued for the interpreter actor");
  assert!(h.mailbox.step() && !h.mailbox.pending(), "taking that turn consumes the wake");
}

#[test]
fn actor_graph_interpreter_driver_rejects_starved_timer_on_resume_mutant() {
  let traces = load::<Action, State>(include_str!("actor_graph_interpreter_driver_starve_timer_on_resume_traces.json"));
  let mut h = Harness::new();
  let diff = mismatch(&traces["timerDueFiresOnResumeTest"], |a| h.apply(a)).expect("mutant must diverge");
  assert_eq!(diff.step, 8);
  assert_eq!(diff.action, Action::HandleResume);
  assert_eq!((diff.actual.current_limit, diff.expected.current_limit), (0, 1));
  assert_eq!((diff.actual.timer_fires, diff.expected.timer_fires), (1, 0));
  assert!(!diff.actual.timer_due && diff.expected.timer_due);
  assert!(!diff.actual.timer_armed && diff.expected.timer_armed);
}

#[test]
fn actor_graph_interpreter_driver_rejects_starved_timer_behind_short_circuit_mutant() {
  let traces =
    load::<Action, State>(include_str!("actor_graph_interpreter_driver_starve_timer_behind_short_circuit_traces.json"));
  let mut h = Harness::new();
  let diff = mismatch(&traces["shortCircuitTimerOnResumeTest"], |a| h.apply(a)).expect("mutant must diverge");
  assert_eq!(diff.action, Action::HandleResume);
  assert_eq!((diff.actual.timer_fires, diff.expected.timer_fires), (1, 0));
  assert!(!diff.actual.starved_due_timer && diff.expected.starved_due_timer);
  assert_eq!((diff.actual.short_circuit, diff.expected.short_circuit), (2, 1));
}

#[test]
fn actor_graph_interpreter_driver_rejects_skipped_backlog_after_timer_mutant() {
  let traces =
    load::<Action, State>(include_str!("actor_graph_interpreter_driver_skip_backlog_after_timer_traces.json"));
  let mut h = Harness::new();
  let diff = mismatch(&traces["shortCircuitTimerOnResumeTest"], |a| h.apply(a)).expect("mutant must diverge");
  assert_eq!(diff.action, Action::HandleResume);
  assert_eq!((diff.actual.timer_fires, diff.expected.timer_fires), (1, 1));
  assert_eq!((diff.actual.short_circuit, diff.expected.short_circuit), (2, 3));
  assert_eq!((diff.actual.current_limit, diff.expected.current_limit), (0, 0));
}

#[test]
fn actor_graph_interpreter_driver_rejects_undercharged_async_budget_mutant() {
  let traces =
    load::<Action, State>(include_str!("actor_graph_interpreter_driver_undercharged_async_budget_traces.json"));
  let mut h = Harness::new();
  let diff = mismatch(&traces["syncLimitResumeTest"], |a| h.apply(a)).expect("mutant must diverge");
  assert_eq!(diff.step, 5);
  assert_eq!(diff.action, Action::DeliverAsyncWake);
  assert_eq!((diff.actual.current_limit, diff.expected.current_limit), (0, 1));
  assert_eq!((diff.actual.resume_pending, diff.expected.resume_pending), (true, false));
  assert_eq!(diff.actual.async_pending, 1);
  assert!(h.mailbox.pending(), "exhausted async turn must queue a Resume message in the actor mailbox");
}

#[test]
fn actor_graph_interpreter_driver_rejects_undercharged_timer_budget_mutant() {
  let traces =
    load::<Action, State>(include_str!("actor_graph_interpreter_driver_undercharged_timer_budget_traces.json"));
  let mut h = Harness::new();
  let diff = mismatch(&traces["timerSyncLimitResumeTest"], |a| h.apply(a)).expect("mutant must diverge");
  assert_eq!(diff.step, 6);
  assert_eq!(diff.action, Action::DeliverTimerTick);
  assert_eq!((diff.actual.current_limit, diff.expected.current_limit), (0, 1));
  assert_eq!(diff.actual.pending_events, 1);
  assert_eq!((diff.actual.resume_pending, diff.expected.resume_pending), (true, false));
  assert!(h.mailbox.pending(), "exhausted timer turn must queue a Resume message in the actor mailbox");
}

#[test]
fn runtime_driver_progresses_automatically_without_tick() {
  let (_sys, sup) = start_pooled("RuntimeTimer");
  let (m, (tx, rx)) = (Arc::new(Metrics::default()), mpsc::channel());
  let mut b = GraphDsl::new();
  b.add(TimedClosed(m.clone(), tx, 3));
  StreamMaterializer::defaults().with_supervisor(&sup).materialize_graph(&b.build_closed().unwrap()).unwrap();
  assert_eq!((0..3).map(|_| rx.recv_timeout(TestTime::dilated(WAIT)).unwrap()).collect::<Vec<_>>(), vec![1, 2, 3]);
  wait_until(|| m.post_stop.load(SeqCst) == 1, "post_stop");

  let spawn = |name, limit, counter| {
    let (sys, sup) = start_pooled(name);
    let mat = StreamMaterializer::from_attributes(Attributes::from_attribute(SyncProcessingLimitAttribute::new(limit)))
      .with_supervisor(&sup);
    let (m, bnd) = (Arc::new(Metrics::default()), ActorOutputBoundary::<i32>::new());
    let (gi, cb, sub, rx) = wire_graph(&bnd, counter, None, &m);
    let aref = mat.materialize_interpreter(gi, None).unwrap();
    (sys, sup, mat, m, aref, cb, sub, rx, bnd)
  };
  let recv = |rx: &mpsc::Receiver<Result<i32, StreamError>>| rx.recv_timeout(TestTime::dilated(WAIT)).unwrap();
  let wait_done = |a: &ActorRef, m: &Metrics| {
    wait_until(|| a.is_terminated(), "terminated");
    assert_eq!(m.post_stop.load(SeqCst), 1);
  };

  for (name, limit, count) in [("RuntimeAsync", 16, 3), ("RuntimeSyncLimit", 2, 8)] {
    let (_sys, _sup, _mat, m, aref, cb, sub, rx, _bnd) = spawn(name, limit, None);
    sub.request(i64::from(count) + 1);
    for v in 0..count {
      wait_until(|| m.pulls.load(SeqCst) > v as usize, "outlet pulled before async send");
      cb.invoke(Some(v));
      assert_eq!(recv(&rx).unwrap(), v);
    }
    cb.invoke(None);
    wait_done(&aref, &m);
  }

  let (_sys, _sup, _mat, m, aref, _, sub, rx, bnd) = spawn("RuntimeBoundary", 16, Some(100));
  let weak = Arc::downgrade(&bnd);
  sub.request(2);
  assert_eq!((recv(&rx).unwrap(), recv(&rx).unwrap()), (100, 101));
  sub.cancel();
  drop((sub, bnd));
  wait_until(|| aref.is_terminated(), "cancel terminate");
  assert!(m.cancel_events.load(SeqCst) == 1 && weak.upgrade().is_none());

  for (name, via_sup) in [("RuntimeMatAbort", false), ("RuntimeSupAbort", true)] {
    let (_sys, sup, mat, m, aref, _, sub, rx, _bnd) = spawn(name, 16, None);
    sub.request(1);
    if via_sup {
      sup.actor_ref().tell(PoisonPill, sup.actor_ref().no_sender());
    } else {
      mat.shutdown();
    }
    assert!(recv(&rx).unwrap_err().downcast_ref::<AbruptTerminationError>().is_some());
    wait_done(&aref, &m);
  }
}

const CALLING_THREAD: &str = "stream-test.calling-thread-dispatcher";
const MISSING_DISPATCHER: &str = "stream-test.no-such-dispatcher";

fn dispatched_materializer(name: &str, dispatcher: &str) -> (ActorSystem, StreamSupervisor, StreamMaterializer) {
  let calling_thread = DispatcherConfig { id: String::from(CALLING_THREAD), kind: DispatcherKind::CallingThread };
  let setup = ActorSystemSetup::empty().and(Dispatchers::new(vec![calling_thread]));
  let sys = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  let sup = StreamSupervisor::start(&sys).expect("supervisor");
  let mat = StreamMaterializer::from_attributes(Attributes::from_attribute(DispatcherAttribute::new(dispatcher)))
    .with_supervisor(&sup);
  (sys, sup, mat)
}

#[test]
fn interpreter_actor_uses_the_configured_dispatcher() {
  for (dispatcher, accepted) in [(MISSING_DISPATCHER, false), (CALLING_THREAD, true)] {
    let (mut sys, _sup, mat) = dispatched_materializer("DriverDispatcher", dispatcher);
    let (m, bnd) = (Arc::new(Metrics::default()), ActorOutputBoundary::<i32>::new());
    let (gi, cb, _sub, _rx) = wire_graph(&bnd, None, None, &m);
    let spawned = mat.materialize_interpreter(gi, None);
    assert_eq!(spawned.is_ok(), accepted, "dispatcher {dispatcher}");
    cb.invoke(None);
    sys.run_until_idle();
    assert!(spawned.map_or(true, |aref| aref.is_terminated()), "dispatcher {dispatcher}");
  }
}

#[test]
fn spawn_failure_aborts_the_started_stages() {
  let (mut sys, _sup, mat) = dispatched_materializer("DriverSpawnFailure", MISSING_DISPATCHER);
  let (m, bnd) = (Arc::new(Metrics::default()), ActorOutputBoundary::<i32>::new());
  let (gi, _cb, sub, rx) = wire_graph(&bnd, None, None, &m);
  sub.request(1);
  assert!(mat.materialize_interpreter(gi, None).is_err());
  sys.run_until_idle();
  assert_eq!(m.post_stop.load(SeqCst), 1, "started stages must receive postStop");
  let aborted = rx.try_recv().expect("downstream must be failed").expect_err("abort");
  assert!(aborted.downcast_ref::<AbruptTerminationError>().is_some());
  assert_eq!(mat.retained_count(), 0);
}

#[test]
fn stream_completing_during_startup_releases_its_retention() {
  let (_sys, sup) = start_pooled("DriverStartupDone");
  let mat = StreamMaterializer::defaults().with_supervisor(&sup);
  let actors: Vec<ActorRef> = (0..STARTUP_RUNS)
    .map(|_| {
      let mut done = StageLogic::new(vec![], vec![]);
      done.set_pre_start(|cx| {
        cx.complete_stage();
        Ok(())
      });
      mat.materialize_interpreter(GraphInterpreter::new(vec![done], vec![]), None).expect("materialize")
    })
    .collect();
  wait_until(|| actors.iter().all(ActorRef::is_terminated), "every interpreter stops");
  wait_until(|| mat.retained_count() == 0, "a stream that completed during startup must release its retention");
}

const STARTUP_RUNS: usize = 2_000;

#[test]
fn stage_that_stops_the_supervisor_during_start_still_gets_post_stop() {
  let (_sys, sup) = start_pooled("DriverStartRefused");
  let mat = StreamMaterializer::defaults().with_supervisor(&sup);
  let stopped = Arc::new(AtomicUsize::new(0));
  let mut stage = StageLogic::new(vec![], vec![]);
  let supervisor = sup.actor_ref().clone();
  stage.set_pre_start(move |cx| {
    cx.set_keep_going(true);
    supervisor.tell(PoisonPill, supervisor.no_sender());
    Ok(())
  });
  let counter = stopped.clone();
  stage.set_post_stop(move || _ = counter.fetch_add(1, SeqCst));
  // The stage starts on the actor's thread, so the stop may also come before the actor is retained.
  drop(mat.materialize_interpreter(GraphInterpreter::new(vec![stage], vec![]), None));
  wait_until(|| sup.actor_ref().is_terminated(), "the supervisor stops with its island actor");
  assert_eq!(stopped.load(SeqCst), 1, "a started stage must receive postStop");
}

const INLINE: &str = "stream-test.inline-dispatcher";

/// Runs each task on the caller's thread, and counts the ones that are over.
#[derive(Clone, Default)]
struct InlineExecutor(Arc<AtomicUsize>);
impl DispatcherExecutor for InlineExecutor {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    task.run();
    self.0.fetch_add(1, SeqCst);
    Ok(())
  }

  fn shutdown(&self) {}
}
impl DispatcherExecutorFactory for InlineExecutor {
  fn create(&self, _: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

#[test]
fn async_input_wake_runs_an_inline_interpreter_without_deadlocking_the_producer() {
  let inline = InlineExecutor::default();
  let disp = Dispatchers::with_defaults().with_executor(INLINE, Arc::new(inline.clone()), Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(disp);
  let mut sys = ActorSystem::with_setup("DriverInlineWake", Arc::new(ChannelBoundary::new()), setup);
  let sup = StreamSupervisor::start(&sys).expect("supervisor");
  let mat = StreamMaterializer::from_attributes(Attributes::from_attribute(DispatcherAttribute::new(INLINE)))
    .with_supervisor(&sup);
  let (m, bnd) = (Arc::new(Metrics::default()), ActorOutputBoundary::<i32>::new());
  let (gi, cb, sub, rx) = wire_graph(&bnd, None, None, &m);
  mat.materialize_interpreter(gi, None).expect("materialize");
  // `/system` starts the supervisor on a thread of its own. Only then does the supervisor, which
  // this thread drives, have the interpreter to start.
  let deadline = Instant::now() + TestTime::dilated(WAIT);
  while inline.0.load(SeqCst) == 0 && Instant::now() < deadline {
    sys.run_until_idle();
    thread::sleep(TestTime::dilated(Duration::from_millis(1)));
  }
  assert!(inline.0.load(SeqCst) > 0, "the interpreter starts");
  let (done_tx, done_rx) = mpsc::channel();
  thread::spawn(move || {
    sub.request(1);
    cb.invoke(Some(7));
    _ = done_tx.send(());
  });
  if done_rx.recv_timeout(TestTime::dilated(WAIT)).is_err() {
    mem::forget((sys, sup, mat));
    panic!("producers must return while the interpreter runs inline");
  }
  assert_eq!(rx.recv_timeout(TestTime::dilated(WAIT)).expect("element").expect("ok"), 7);
}

struct DeciderProbe(Arc<Mutex<Vec<bool>>>);
impl GraphStage for DeciderProbe {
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
    ctx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let resumes = ctx.inherited().supervision_decider().keeps_stage_open(&StreamError::from_message("probe"));
    self.0.lock().unwrap().push(resumes);
    let mut logic = StageLogic::new(vec![], vec![]);
    logic.set_pre_start(|cx| {
      cx.complete_stage();
      Ok(())
    });
    Ok((logic, NotUsed))
  }
}

#[test]
fn materialize_graph_applies_materializer_default_attributes() {
  let (_sys, sup) = start_pooled("DriverMatDefaults");
  let seen = Arc::new(Mutex::new(Vec::new()));
  let mut b = GraphDsl::new();
  b.add(DeciderProbe(seen.clone()));
  let graph = b.build_closed().expect("closed graph");
  let base = StreamMaterializer::defaults().with_supervisor(&sup);
  let resuming = base.with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  resuming.materialize_graph(&graph).expect("first run");
  resuming.materialize_graph(&graph).expect("reused blueprint");
  base.materialize_graph(&graph).expect("default materializer");
  assert_eq!(*seen.lock().unwrap(), vec![true, true, false], "stages inherit the materializer's default decider");
}

struct Discard;
impl InHandler for Discard {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.grab::<i32>(IN0).map(drop)
  }
}

fn after_delay_graph(m: &Arc<Metrics>) -> GraphInterpreter {
  let mut src = StageLogic::new(vec![], vec![0]);
  src.set_out_handler(0, Box::new(TestOut(None, m.clone())));
  count_stop(&mut src, None, m.clone());
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_in_handler(0, Box::new(Discard));
  sink.set_attributes(&Attributes::cancellation_strategy(CancellationStrategy::after_delay(
    TIMER_DELAY,
    CancellationStrategy::CompleteStage,
  )));
  let metrics = m.clone();
  sink.set_pre_start(move |cx| {
    cx.cancel(IN0, None);
    metrics.cancel_requested.store(true, SeqCst);
    Ok(())
  });
  GraphInterpreter::new(vec![src, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
}

#[test]
fn deferred_after_delay_cancellation_reaches_upstream_under_the_driver() {
  let (_sys, sup) = start_pooled("DriverAfterDelay");
  let m = Arc::new(Metrics::default());
  let gi = after_delay_graph(&m);
  let aref =
    StreamMaterializer::defaults().with_supervisor(&sup).materialize_interpreter(gi, None).expect("materialize");
  wait_until(|| m.cancel_events.load(SeqCst) == 1, "the delayed cancellation must reach upstream once");
  wait_until(|| aref.is_terminated(), "the stream completes after the deferred cancellation");
}

/// A transport that reports no platform time, so neither the system nor the supervisor has a clock.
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

fn keep_going() -> StageLogic {
  let mut stage = StageLogic::new(vec![], vec![]);
  stage.set_pre_start(|cx| {
    cx.set_keep_going(true);
    Ok(())
  });
  stage
}

#[test]
fn clockless_hosting_rejects_an_after_delay_cancellation_it_cannot_time() {
  let mut sys = ActorSystem::new("DriverClockless", Arc::new(Clockless(ChannelBoundary::new())));
  let sup = StreamSupervisor::start(&sys).expect("supervisor");
  assert!(sup.clock().is_none(), "the boundary supplies no clock");
  let mat = StreamMaterializer::defaults().with_supervisor(&sup);
  let m = Arc::new(Metrics::default());
  assert!(mat.materialize_interpreter(after_delay_graph(&m), None).is_err(), "no clock can fire the delay");
  assert_eq!(mat.retained_count(), 0, "the rejected graph is not retained");
  let timeless = mat.materialize_interpreter(GraphInterpreter::new(vec![keep_going()], vec![]), None);
  assert!(timeless.is_ok(), "a graph that needs no time still runs without a clock");
  let clocked = mat.with_attributes(Attributes::none()).with_clock(SharedClock::new(m.clone()));
  assert!(clocked.materialize_interpreter(after_delay_graph(&m), None).is_ok(), "an installed clock times it");
  mat.shutdown();
  sys.run_until_idle();
}

struct Done;
impl GraphStage for Done {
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
    logic.set_pre_start(|cx| {
      cx.complete_stage();
      Ok(())
    });
    Ok((logic, NotUsed))
  }
}

/// Two stages: the graph scope `graph` encloses both, and `inner` scopes only the second.
fn scoped_graph(graph: Attributes, inner: Attributes) -> ClosedGraph<NotUsed> {
  let fragment = GraphFragment::new(move |b| {
    b.add(Done);
    b.add_with_attributes(Done, inner);
    Ok(((), b.not_used()))
  });
  let mut b = GraphDsl::new();
  fragment.with_attributes(graph).add_to(&mut b).expect("embed");
  b.build_closed().expect("closed graph")
}

// A dispatcher makes an island of what it scopes (`Attributes.scala:86-92`, `TraversalBuilder.scala:478-481`),
// so the most specific one wins (`AttributesSpec.scala:314-337`).
#[test]
fn materialize_graph_hosts_each_island_on_its_most_specific_dispatcher() {
  let (mut sys, _sup, mat) = dispatched_materializer("DriverGraphDispatcher", DispatcherAttribute::DEFAULT_DISPATCHER);
  let (missing, calling) = (Attributes::dispatcher(MISSING_DISPATCHER), Attributes::dispatcher(CALLING_THREAD));
  let cases = [
    (missing.clone(), Attributes::none(), false, "a dispatcher scoping the whole graph hosts the island"),
    (calling.clone(), Attributes::none(), true, "the graph's registered dispatcher hosts the island"),
    (Attributes::none(), missing.clone(), false, "a dispatcher scoping one stage hosts an island of that stage"),
    (Attributes::none(), calling.clone(), true, "the stage's registered dispatcher hosts its island"),
    (calling.clone(), missing.clone(), false, "the inner stage scope picks the dispatcher of its island"),
    (missing.clone(), calling, false, "the stage outside the inner scope stays on the graph's dispatcher"),
  ];
  for (graph, inner, accepted, why) in cases {
    assert_eq!(mat.materialize_graph(&scoped_graph(graph, inner)).is_ok(), accepted, "{why}");
    sys.run_until_idle();
  }
  let each_stage = |declare: &dyn Fn() -> Attributes| {
    let mut b = GraphDsl::new();
    b.add_with_attributes(Done, declare());
    b.add_with_attributes(Done, declare());
    b.build_closed().expect("closed graph")
  };
  let shared = each_stage(&|| missing.clone());
  assert!(mat.materialize_graph(&shared).is_err(), "a declaration shared by the stages hosts each of them");
  let separate = each_stage(&|| Attributes::dispatcher(MISSING_DISPATCHER));
  assert!(mat.materialize_graph(&separate).is_err(), "equal declarations made per stage host each of them");
  sys.run_until_idle();
}

#[test]
fn spawn_refused_by_a_stopping_supervisor_returns_err() {
  assert!(stopping_supervisor_refuses_spawn());
}

fn stopping_supervisor_refuses_spawn() -> bool {
  let b = Arc::new(ChannelBoundary::new());
  let disp = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, b.default_dispatcher_executor_factory().unwrap(), Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, b.internal_dispatcher_executor_factory().unwrap(), Throughput::new(5))
    .with_executor(INLINE, Arc::new(InlineExecutor::default()), Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(disp);
  let sys = ActorSystem::with_setup("DriverSpawnRefused", b, setup);
  let sup = StreamSupervisor::start(&sys).expect("supervisor");
  let mat = StreamMaterializer::from_attributes(Attributes::from_attribute(DispatcherAttribute::new(INLINE)))
    .with_supervisor(&sup);
  let late = mat.with_attributes(Attributes::none());
  let refused = Arc::new(Mutex::new(None));
  let outcome = refused.clone();
  let mut first = keep_going();
  first.set_post_stop(move || {
    let hosted = late.materialize_interpreter(GraphInterpreter::new(vec![keep_going()], vec![]), None);
    *outcome.lock().unwrap() = Some(hosted.is_err());
  });
  mat.materialize_interpreter(GraphInterpreter::new(vec![first], vec![]), None).expect("first island");
  sup.actor_ref().tell(PoisonPill, sup.actor_ref().no_sender());
  wait_until(|| refused.lock().unwrap().is_some(), "the first island stops with its supervisor");
  let rejected = refused.lock().unwrap().expect("spawn result");
  wait_until(|| mat.retained_count() == 0, "the refused island leaves no retention");
  rejected
}

/// Asks the running streams, whose actors answer on the threads of the pool.
fn live_snapshots(mat: &StreamMaterializer) -> Vec<StreamSnapshot> {
  let mut answer = MaterializerState::stream_snapshots(mat).expect("a supervised materializer");
  let deadline = Instant::now() + TestTime::dilated(WAIT);
  loop {
    if let Poll::Ready(snapshots) = Pin::new(&mut answer).poll(&mut Context::from_waker(Waker::noop())) {
      return snapshots.expect("every stream answers");
    }
    assert!(Instant::now() < deadline, "every stream answers in time");
    thread::sleep(TestTime::dilated(Duration::from_millis(2)));
  }
}

fn hosted_connections(mat: &StreamMaterializer) -> Vec<Vec<ConnectionSnapshotState>> {
  let snapshots = live_snapshots(mat);
  let interpreters = snapshots.iter().flat_map(|snapshot| snapshot.active_interpreters());
  interpreters
    .map(|interpreter| match interpreter {
      | InterpreterSnapshot::Running { connections, .. } => connections.clone(),
      | InterpreterSnapshot::Uninitialized { .. } => Vec::new(),
    })
    .collect()
}

#[test]
fn hosted_graph_snapshot_reports_the_interpreter_topology() {
  let (sys, sup) = start_pooled("DriverSnapshot");
  let mat = StreamMaterializer::defaults().with_supervisor(&sup);
  mat.materialize_interpreter(GraphInterpreter::new(vec![keep_going()], vec![]), None).expect("zero-port graph");
  assert_eq!(hosted_connections(&mat), vec![Vec::new()], "a zero-port graph has no connections");
  mat.shutdown();
  let sup2 = StreamSupervisor::start(&sys).expect("second supervisor");
  let mat = StreamMaterializer::defaults().with_supervisor(&sup2);
  let (m, bnd) = (Arc::new(Metrics::default()), ActorOutputBoundary::<i32>::new());
  let (gi, _cb, _sub, _rx) = wire_graph(&bnd, None, None, &m);
  mat.materialize_interpreter(gi, None).expect("one-edge graph");
  assert_eq!(hosted_connections(&mat).iter().map(Vec::len).collect::<Vec<_>>(), [1], "one edge, one connection");
}

fn delayed_with_post_stop(stopped: &Arc<AtomicBool>) -> GraphInterpreter {
  let flag = stopped.clone();
  let mut src = StageLogic::new(vec![], vec![0]);
  src.set_out_handler(0, Box::new(TestOut(None, Arc::new(Metrics::default()))));
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_in_handler(0, Box::new(Discard));
  sink.set_attributes(&Attributes::cancellation_strategy(CancellationStrategy::after_delay(
    TIMER_DELAY,
    CancellationStrategy::CompleteStage,
  )));
  sink.set_pre_start(|cx| {
    cx.set_keep_going(true);
    Ok(())
  });
  sink.set_post_stop(move || flag.store(true, SeqCst));
  GraphInterpreter::new(vec![src, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
}

#[test]
fn refused_initialized_interpreter_runs_post_stop() {
  let mut sys = ActorSystem::new("DriverRefusedTeardown", Arc::new(Clockless(ChannelBoundary::new())));
  let sup = StreamSupervisor::start(&sys).expect("supervisor");
  let mat = StreamMaterializer::defaults().with_supervisor(&sup);

  let delay_stopped = Arc::new(AtomicBool::new(false));
  let mut gi = delayed_with_post_stop(&delay_stopped);
  gi.init();
  assert!(mat.materialize_interpreter(gi, None).is_err(), "clockless AfterDelay must be refused");
  assert!(delay_stopped.load(SeqCst), "refused initialized interpreter must run post_stop");

  let uninit_stopped = Arc::new(AtomicBool::new(false));
  assert!(mat.materialize_interpreter(delayed_with_post_stop(&uninit_stopped), None).is_err());
  assert!(!uninit_stopped.load(SeqCst), "uninitialized refused interpreter must not run post_stop");

  mat.shutdown();
  let shutdown_stopped = Arc::new(AtomicBool::new(false));
  let flag = shutdown_stopped.clone();
  let mut live = keep_going();
  live.set_post_stop(move || flag.store(true, SeqCst));
  let mut gi_shutdown = GraphInterpreter::new(vec![live], vec![]);
  gi_shutdown.init();
  assert!(mat.materialize_interpreter(gi_shutdown, None).is_err(), "shut-down materializer must refuse hosting");
  assert!(shutdown_stopped.load(SeqCst), "interpreter refused after shutdown must run post_stop");
  sys.run_until_idle();
}

#[test]
fn hosted_graph_snapshot_preserves_already_stopped_stages() {
  let (_sys, sup) = start_pooled("DriverStoppedSnapshot");
  let mat = StreamMaterializer::defaults().with_supervisor(&sup);
  let mut done = StageLogic::new(vec![], vec![]);
  done.set_pre_start(|cx| {
    cx.complete_stage();
    Ok(())
  });
  let mut gi = GraphInterpreter::new(vec![done, keep_going()], vec![]);
  gi.init();
  assert!(gi.stage(0).is_finalized() && !gi.stage(1).is_finalized());
  mat.materialize_interpreter(gi, None).expect("materialize initialized graph");
  let snapshots = live_snapshots(&mat);
  let (logics, stopped) = snapshots
    .iter()
    .flat_map(|s| s.active_interpreters())
    .find_map(|i| match i {
      | InterpreterSnapshot::Running { logics, stopped_logics, .. } => Some((logics.clone(), stopped_logics.clone())),
      | InterpreterSnapshot::Uninitialized { .. } => None,
    })
    .expect("running interpreter snapshot");
  assert_eq!(logics.len(), 2, "both stages appear in logics");
  assert!(logics[0].is_stopped(), "already-finalized stage 0 must be marked stopped");
  assert!(!logics[1].is_stopped(), "live stage 1 must not be marked stopped");
  assert_eq!(stopped, vec![logics[0].clone()], "stopped_logics must include already-finalized stage 0");
  mat.shutdown();
}

#[test]
fn materialize_graph_honors_most_specific_stacked_graph_dispatcher() {
  let (mut sys, _sup, mat) =
    dispatched_materializer("DriverStackedDispatcher", DispatcherAttribute::DEFAULT_DISPATCHER);
  let (missing, calling) = (Attributes::dispatcher(MISSING_DISPATCHER), Attributes::dispatcher(CALLING_THREAD));
  let stacked = |first: Attributes, second: Attributes, inner: Attributes| {
    let fragment = GraphFragment::new(move |b| {
      b.add(Done);
      b.add_with_attributes(Done, inner);
      Ok(((), b.not_used()))
    });
    let mut b = GraphDsl::new();
    fragment.with_attributes(first).add_attributes(second).add_to(&mut b).expect("embed");
    b.build_closed().expect("closed graph")
  };
  let cases = [
    (missing.clone(), calling.clone(), Attributes::none(), true, "add_attributes overrides with_attributes"),
    (calling.clone(), missing.clone(), Attributes::none(), false, "more-specific missing overrides registered"),
    (missing.clone(), calling, missing, false, "the inner stage dispatcher beats the stacked graph scope"),
  ];
  for (first, second, inner, accepted, why) in cases {
    assert_eq!(mat.materialize_graph(&stacked(first, second, inner)).is_ok(), accepted, "{why}");
    sys.run_until_idle();
  }
}

#[test]
fn single_stage_and_nested_inner_dispatchers_override_the_graph_dispatcher() {
  let (mut sys, _sup, mat) =
    dispatched_materializer("DriverSingleStageInnerDispatcher", DispatcherAttribute::DEFAULT_DISPATCHER);
  let (missing, calling) = (Attributes::dispatcher(MISSING_DISPATCHER), Attributes::dispatcher(CALLING_THREAD));
  let single = |graph: Attributes, inner: Attributes| {
    let fragment = GraphFragment::new(move |b| {
      b.add_with_attributes(Done, inner);
      Ok(((), b.not_used()))
    });
    let mut b = GraphDsl::new();
    fragment.with_attributes(graph).add_to(&mut b).expect("embed");
    b.build_closed().expect("closed graph")
  };
  let nested = |outer: Attributes, inner: Attributes| {
    let inner_frag = GraphFragment::new(|b| {
      b.add(Done);
      b.add(Done);
      Ok(((), b.not_used()))
    })
    .with_attributes(inner);
    let outer_frag = GraphFragment::new(move |b| {
      inner_frag.add_to(b)?;
      Ok(((), b.not_used()))
    })
    .with_attributes(outer);
    let mut b = GraphDsl::new();
    outer_frag.add_to(&mut b).expect("embed");
    b.build_closed().expect("closed graph")
  };
  let mut direct = GraphDsl::new();
  direct.add_with_attributes(Done, missing.clone());
  let direct_single = direct.build_closed().expect("closed graph");
  let cases = [
    (direct_single, false, "a dispatcher on a stage added directly hosts that stage"),
    (single(calling.clone(), missing.clone()), false, "the dispatcher of the only stage overrides the graph's"),
    (single(Attributes::none(), missing.clone()), false, "the dispatcher of the only stage hosts it"),
    (nested(calling, missing.clone()), false, "the dispatcher of a nested fragment overrides the graph's"),
    (nested(Attributes::none(), missing), false, "the dispatcher of a nested fragment hosts its stages"),
  ];
  for (graph, accepted, why) in cases {
    assert_eq!(mat.materialize_graph(&graph).is_ok(), accepted, "{why}");
    sys.run_until_idle();
  }
}

#[test]
fn due_timer_does_not_starve_while_resume_is_pending() {
  let mailbox = StepExecutor::default();
  let disp = Dispatchers::with_defaults().with_executor(STEPPED, Arc::new(mailbox.clone()), Throughput::new(1));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(disp);
  let mut sys = ActorSystem::with_setup("DriverTimerFairness", Arc::new(ChannelBoundary::new()), setup);
  let sup = StreamSupervisor::start(&sys).expect("supervisor");
  let m = Arc::new(Metrics::default());
  let clk = SharedClock::new(m.clone());
  let timers = StageTimerRegistry::new(clk.clone());
  let attrs = Attributes::from_attribute(SyncProcessingLimitAttribute::new(2))
    .and(&Attributes::from_attribute(DispatcherAttribute::new(STEPPED)));
  let mat = StreamMaterializer::from_attributes(attrs).with_supervisor(&sup).with_clock(clk);

  let async_runs = Arc::new(AtomicUsize::new(0));
  let runs_hook = async_runs.clone();
  let mut stage = StageLogic::new(vec![], vec![]);
  stage.set_pre_start(|cx| {
    cx.set_keep_going(true);
    Ok(())
  });
  timers.install(&mut stage, 0, Box::new(TestTimer(m.clone(), None)));
  let cb = stage.async_callback(move |_, (): ()| {
    runs_hook.fetch_add(1, SeqCst);
    Ok(())
  });
  mat.materialize_interpreter(GraphInterpreter::new(vec![stage], vec![]), Some(timers.clone())).expect("materialize");

  let drain = |sys: &mut ActorSystem| {
    sys.run_until_idle();
    while mailbox.step() {
      sys.run_until_idle();
    }
  };
  mailbox.await_run(&mut sys);
  drain(&mut sys);

  timers.stage_timers(0).schedule_once(TIMER_KEY, TIMER_DELAY);
  drain(&mut sys);

  for _ in 0..3 {
    cb.invoke(());
  }
  sys.run_until_idle();
  assert!(mailbox.step(), "first async turn runs");
  sys.run_until_idle();
  assert_eq!(async_runs.load(SeqCst), 2, "first turn exhausts SyncProcessingLimit(2)");

  m.clock_nanos.fetch_add(TIMER_DELAY.as_nanos() as u64, SeqCst);

  for _ in 0..20 {
    if m.timer_fires.load(SeqCst) > 0 {
      break;
    }
    cb.invoke(());
    cb.invoke(());
    sys.run_until_idle();
    assert!(mailbox.step(), "driver must remain active");
    sys.run_until_idle();
  }

  let (fired, ran) = (m.timer_fires.load(SeqCst), async_runs.load(SeqCst));
  mat.shutdown();
  mailbox.await_run(&mut sys);
  drain(&mut sys);
  assert_eq!(
    fired, 1,
    "due stage timer starved while Resume was continuously pending (async_runs={ran}, timer_fires={fired})"
  );
}

#[test]
fn queued_async_callback_does_not_starve_under_repeating_timer_with_limit_one() {
  let mailbox = StepExecutor::default();
  let disp = Dispatchers::with_defaults().with_executor(STEPPED, Arc::new(mailbox.clone()), Throughput::new(1));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(disp);
  let mut sys = ActorSystem::with_setup("DriverAsyncFairness", Arc::new(ChannelBoundary::new()), setup);
  let sup = StreamSupervisor::start(&sys).expect("supervisor");
  let m = Arc::new(Metrics::default());
  let clk = SharedClock::new(m.clone());
  let timers = StageTimerRegistry::new(clk.clone());
  let attrs = Attributes::from_attribute(SyncProcessingLimitAttribute::new(1))
    .and(&Attributes::from_attribute(DispatcherAttribute::new(STEPPED)));
  let mat = StreamMaterializer::from_attributes(attrs).with_supervisor(&sup).with_clock(clk);

  let async_runs = Arc::new(AtomicUsize::new(0));
  let runs_hook = async_runs.clone();
  let mut stage = StageLogic::new(vec![], vec![]);
  stage.set_pre_start(|cx| {
    cx.set_keep_going(true);
    Ok(())
  });
  timers.install(&mut stage, 0, Box::new(TestTimer(m.clone(), None)));
  let cb = stage.async_callback(move |_, (): ()| {
    runs_hook.fetch_add(1, SeqCst);
    Ok(())
  });
  mat.materialize_interpreter(GraphInterpreter::new(vec![stage], vec![]), Some(timers.clone())).expect("materialize");

  let drain = |sys: &mut ActorSystem| {
    sys.run_until_idle();
    while mailbox.step() {
      sys.run_until_idle();
    }
  };
  mailbox.await_run(&mut sys);
  drain(&mut sys);

  timers.stage_timers(0).schedule_with_fixed_delay(TIMER_KEY, TIMER_DELAY, Duration::from_millis(1));
  drain(&mut sys);

  cb.invoke(());
  cb.invoke(());
  sys.run_until_idle();
  assert!(mailbox.step(), "first async turn runs");
  sys.run_until_idle();
  assert_eq!(
    async_runs.load(SeqCst),
    1,
    "first turn exhausts SyncProcessingLimit(1) and leaves second callback queued"
  );

  m.clock_nanos.fetch_add(TIMER_DELAY.as_nanos() as u64, SeqCst);

  for _ in 0..10 {
    if async_runs.load(SeqCst) >= 2 {
      break;
    }
    m.clock_nanos.fetch_add(Duration::from_millis(1).as_nanos() as u64, SeqCst);
    sys.run_until_idle();
    assert!(mailbox.step(), "driver must remain active");
    sys.run_until_idle();
  }

  let (fired, ran) = (m.timer_fires.load(SeqCst), async_runs.load(SeqCst));
  mat.shutdown();
  mailbox.await_run(&mut sys);
  drain(&mut sys);
  assert!(
    ran >= 2 && fired >= 1,
    "queued async callback starved under repeating due timer with SyncProcessingLimit(1) (async_runs={ran}, timer_fires={fired})"
  );
}

#[test]
fn stopping_wired_stage_releases_timer_before_registry_shutdown() {
  let m = Arc::new(Metrics::default());
  let reg = StageTimerRegistry::new(SharedClock::new(m.clone()));
  let (mut gi, ..) = wire_graph(&ActorOutputBoundary::new(), None, Some(&reg), &m);
  gi.init();
  reg.stage_timers(0).schedule_once(TIMER_KEY, TIMER_DELAY);
  assert!(reg.has_handler(0) && reg.queued() == 1);
  gi.finish();
  assert_eq!(m.post_stop.load(SeqCst), 1);
  assert!(!reg.has_handler(0) && reg.queued() == 0);
}

#[test]
fn stopping_timed_closed_releases_repeating_timer() {
  let m = Arc::new(Metrics::default());
  let reg = StageTimerRegistry::new(SharedClock::new(m.clone()));
  let env = MaterializationEnv::empty().with_timers(reg.clone());
  let attrs = Attributes::none();
  let ctx = CreateContext::new(&attrs, &env);
  let stage = TimedClosed(m.clone(), mpsc::channel().0, 3);
  let (logic, _) = stage.create_logic_and_materialized_value(vec![], vec![], &ctx).unwrap();
  let mut gi = GraphInterpreter::new(vec![logic], vec![]);
  gi.init();
  assert!(reg.has_handler(0) && reg.queued() == 1);
  gi.finish();
  assert_eq!(m.post_stop.load(SeqCst), 1);
  assert!(!reg.has_handler(0) && reg.queued() == 0);
}

#[test]
fn actor_graph_interpreter_driver_rejects_early_cancel_mutant() {
  let traces = load::<Action, State>(include_str!("actor_graph_interpreter_driver_early_cancel_traces.json"));
  let mut h = Harness::new();
  let diff = mismatch(&traces["afterDelayTest"], |a| h.apply(a)).expect("mutant must diverge");
  assert_eq!(diff.action, Action::StartAfterDelay);
  assert!(!diff.actual.boundary_cancelled && diff.expected.boundary_cancelled);
}

#[test]
fn actor_graph_interpreter_driver_rejects_live_completion_mutant() {
  let traces = load::<Action, State>(include_str!("actor_graph_interpreter_driver_live_completion_traces.json"));
  let mut h = Harness::new();
  let diff = mismatch(&traces["asyncCallbackAutoProgressTest"], |a| h.apply(a)).expect("mutant must diverge");
  assert_eq!(diff.action, Action::CompleteGraph);
  assert_eq!(diff.actual.driver_state, "Stopped");
  assert_eq!(diff.expected.driver_state, "Running");
}

#[test]
fn actor_graph_interpreter_driver_rejects_leaked_timer_mutant() {
  let traces = load::<Action, State>(include_str!("actor_graph_interpreter_driver_leaked_timer_traces.json"));
  let mut h = Harness::new();
  let diff = mismatch(&traces["abruptShutdownAbortsLiveGraphTest"], |a| h.apply(a)).expect("mutant must diverge");
  assert_eq!(diff.action, Action::AbortDriver);
  assert!(!diff.actual.timer_armed && diff.expected.timer_armed);
}

#[test]
fn actor_graph_interpreter_driver_rejects_clockless_admission_mutant() {
  let traces = load::<Action, State>(include_str!("actor_graph_interpreter_driver_clockless_admission_traces.json"));
  let mut h = Harness::new();
  let diff = mismatch(&traces["missingClockTest"], |a| h.apply(a)).expect("mutant must diverge");
  assert_eq!(diff.action, Action::MissingClock);
  assert_eq!(diff.actual.driver_state, "Refused");
  assert_eq!(diff.expected.driver_state, "PendingCancel");
}

#[test]
fn actor_graph_interpreter_driver_rejects_unowned_admission_mutant() {
  let traces = load::<Action, State>(include_str!("actor_graph_interpreter_driver_unowned_admission_traces.json"));
  let mut h = Harness::new();
  let diff = mismatch(&traces["ownershipRefusedTest"], |a| h.apply(a)).expect("mutant must diverge");
  assert_eq!(diff.action, Action::OwnershipRefused);
  assert_eq!(diff.actual.driver_state, "Refused");
  assert_eq!(diff.expected.driver_state, "PendingCancel");
}
