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

//! Real-path `quint-connect` MBT replay of
//! `crates/actor/kernel/specs/impl/calling_thread_start_order_impl.qnt` (#2908).

use alloc::{format, string::String, vec, vec::Vec};
use core::{
  fmt::{self, Debug, Formatter},
  result::Result as CoreResult,
  sync::atomic::Ordering,
  time::Duration,
};
use std::{
  cell::RefCell,
  rc::Rc,
  sync::{mpsc, Mutex as StdMutex},
  thread::{self, JoinHandle, ThreadId},
};

use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver as ItfReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

use super::per_thread_queue_mbt_test::NegativeControlSpec;
use super::{calling_system, CALLING_ID};
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
    dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  dispatch::{
    mailbox::Mailbox,
    message_queue::{MessagePriority, MessageQueue, MessageQueueFactory, PriorityQueue, UnboundedQueue},
  },
  executor::ActorCell,
  message::Message,
  routing::router_config::{PoolKind, RouterConfig},
  sync::Arc,
  tests::dilated,
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/calling_thread_start_order_impl.qnt";
const BOUNDARY_SPEC: &str = "../../crates/actor/kernel/specs/boundary/calling_thread_start_order_boundary.qnt";
const MAIN: &str = "calling_thread_start_order_impl";
const SEED: &str = "0x2908";
const SAMPLES: usize = 20;
const STEPS: usize = 6;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  started: bool,
  start_held: bool,
  m1_sent: bool,
  m2_sent: bool,
  m2_waiting: bool,
  handled: Vec<i64>,
}

#[derive(Debug)]
struct Divergence {
  action: String,
  model: Observed,
  real: Observed,
}

#[derive(Debug, Default)]
struct Watch {
  walks: usize,
  action: String,
  diverged: bool,
  found: Vec<Divergence>,
}

#[derive(Clone, Copy, Debug)]
enum Start {
  DeferredChild,
  ImmediateRoutee,
}

struct StartupQueues {
  starter: ThreadId,
  first: StdMutex<Option<ActorRef>>,
  ready: mpsc::Sender<ActorRef>,
  start: StdMutex<mpsc::Receiver<()>>,
  gathering: mpsc::Sender<()>,
  release: Arc<StdMutex<mpsc::Receiver<()>>>,
  second_send: mpsc::Sender<()>,
}

impl StartupQueues {
  fn wait_for_start(&self) {
    let first = self.first.lock().unwrap().take().expect("first queue installed");
    self.ready.send(first).unwrap();
    self.start.lock().unwrap().recv_timeout(dilated(Duration::from_secs(5))).expect("start requested");
  }
}

impl MessageQueueFactory for StartupQueues {
  fn create_queue(
    &self,
    owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    if thread::current().id() != self.starter {
      let sending = self.second_send.clone();
      return Arc::new(PriorityQueue::new(
        move |message| {
          if message.downcast_ref::<i64>() == Some(&2) {
            sending.send(()).unwrap();
          }
          MessagePriority::new(0)
        },
        true,
        locks,
      ));
    }
    // The second routee's factory runs after the first queue is installed but before either routee starts.
    if self.first.lock().unwrap().is_some() {
      self.wait_for_start();
      return Arc::new(UnboundedQueue::new(locks));
    }
    *self.first.lock().unwrap() = Some(owner.expect("actor queue").clone());
    let gathering = self.gathering.clone();
    let release = Arc::clone(&self.release);
    Arc::new(PriorityQueue::new(
      move |message| {
        // M1 has left the sender's queue and is being classified for the starting thread's queue.
        if message.downcast_ref::<i64>() == Some(&1) {
          gathering.send(()).unwrap();
          release.lock().unwrap().recv_timeout(dilated(Duration::from_secs(5))).expect("finish gathering");
        }
        MessagePriority::new(0)
      },
      true,
      locks,
    ))
  }
}

#[derive(Default)]
struct Deliveries {
  messages: Vec<i64>,
  held_during_first: bool,
}

struct Recorder(Arc<StdMutex<Deliveries>>);

impl Actor for Recorder {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> CoreResult<(), ActorError> {
    let value = *message.downcast_ref::<i64>().expect("i64 payload");
    let mut delivered = self.0.lock().unwrap();
    delivered.messages.push(value);
    if value == 1 {
      let actor = context.self_ref();
      let mailbox = actor.mailbox_endpoint().expect("actor mailbox");
      delivered.held_during_first = mailbox.resume_owner.load(Ordering::SeqCst) != usize::MAX;
    }
    Ok(())
  }
}

impl Start {
  fn spawn(self, system: &ActorSystem, queues: Arc<StartupQueues>, handled: Arc<StdMutex<Deliveries>>) {
    let executor = system.executor_for_test();
    let mut settings = DispatchSettings::new();
    settings.set_dispatcher_mailbox_kind(CALLING_ID, MailboxKind::Custom(queues.clone(), MailboxSemantics::Unbounded));
    executor.set_dispatch_settings(settings);
    let props = Props::new(move || Recorder(Arc::clone(&handled))).with_dispatcher(CALLING_ID);
    match self {
      | Self::ImmediateRoutee => {
        let pool = props.with_router(RouterConfig::new(PoolKind::RoundRobin, 2));
        executor.try_spawn_user(pool, Some("pool")).unwrap();
      },
      | Self::DeferredChild => {
        let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
        executor.run_until_idle();
        executor.try_spawn_child_from_weak(&parent, props, None, SupervisorStrategy::default_strategy()).unwrap();
        queues.wait_for_start();
        executor.run_until_idle();
      },
    }
  }
}

struct RealStart {
  _system: Arc<ActorSystem>,
  actor: ActorRef,
  handled: Arc<StdMutex<Deliveries>>,
  start: Option<mpsc::Sender<()>>,
  gathering: mpsc::Receiver<()>,
  release: Option<mpsc::Sender<()>>,
  starter: Option<JoinHandle<()>>,
  send_again: Option<mpsc::Sender<()>>,
  second_send: mpsc::Receiver<()>,
  sender: Option<JoinHandle<()>>,
  returned: Option<mpsc::Receiver<()>>,
  m2_sent: bool,
}

impl RealStart {
  fn new(path: Start) -> Self {
    let system = Arc::new(calling_system("CallingThreadStart"));
    let startup_system = Arc::clone(&system);
    let handled = Arc::new(StdMutex::new(Deliveries::default()));
    let recorded = Arc::clone(&handled);
    let (ready, actor) = mpsc::channel();
    let (start, start_rx) = mpsc::channel();
    let (gather_tx, gathering) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let (second_tx, second_send) = mpsc::channel();
    let starter = thread::spawn(move || {
      let queues = Arc::new(StartupQueues {
        starter: thread::current().id(),
        first: StdMutex::new(None),
        ready,
        start: StdMutex::new(start_rx),
        gathering: gather_tx,
        release: Arc::new(StdMutex::new(release_rx)),
        second_send: second_tx,
      });
      path.spawn(&startup_system, queues, recorded);
    });
    Self {
      _system: system,
      actor: actor.recv_timeout(dilated(Duration::from_secs(5))).expect("actor ready"),
      handled,
      start: Some(start),
      gathering,
      release: Some(release),
      starter: Some(starter),
      send_again: None,
      second_send,
      sender: None,
      returned: None,
      m2_sent: false,
    }
  }

  fn send_m1_before_start(&mut self) {
    let actor = self.actor.clone();
    let (sent, returned) = mpsc::channel();
    let (again, next) = mpsc::channel();
    self.send_again = Some(again);
    self.sender = Some(thread::spawn(move || {
      actor.tell(1_i64, actor.no_sender());
      sent.send(()).unwrap();
      if next.recv_timeout(dilated(Duration::from_secs(5))).is_ok() {
        actor.tell(2_i64, actor.no_sender());
        sent.send(()).unwrap();
      }
    }));
    returned.recv_timeout(dilated(Duration::from_secs(5))).expect("M1 sent");
    self.returned = Some(returned);
  }

  fn start_take_over(&mut self) {
    self.start.take().unwrap().send(()).unwrap();
    self.gathering.recv_timeout(dilated(Duration::from_secs(5))).expect("starter gathering M1");
  }

  fn send_m2_during_start(&mut self) {
    self.send_again.take().unwrap().send(()).unwrap();
    self.second_send.recv_timeout(dilated(Duration::from_secs(5))).expect("M2 reached admission");
    let returned = self.returned.as_ref().unwrap().recv_timeout(dilated(Duration::from_millis(20)));
    assert_ne!(returned, Err(mpsc::RecvTimeoutError::Disconnected), "sender panicked");
    self.m2_sent = true;
  }

  fn start_run_and_release(&mut self) {
    self.release.take().unwrap().send(()).unwrap();
    drop(self.send_again.take());
    self.sender.take().unwrap().join().unwrap();
    self.starter.take().unwrap().join().unwrap();
  }

  /// A start takes over what waits in the queues of other threads while it owns `resume_owner`.
  /// What an attached actor has kept it hands on under the lock of the start, so that a sender
  /// waits no longer than `pekko.actor.unstarted-push-timeout` (`RepointableActorRef.scala:267-290`).
  fn keeps_senders_waiting(mailbox: &Mailbox<ActorCell>) -> bool {
    let start_lock = mailbox.unstarted_queue().and_then(|unstarted| unstarted.start_lock());
    mailbox.resume_owner.load(Ordering::SeqCst) != usize::MAX || start_lock.is_some_and(|(lock, _)| lock.is_held())
  }

  fn observe(&self) -> Observed {
    let mailbox = self.actor.mailbox_endpoint().expect("actor mailbox");
    Observed {
      started: mailbox.is_started(),
      start_held: Self::keeps_senders_waiting(mailbox),
      m1_sent: self.returned.is_some(),
      m2_sent: self.m2_sent,
      m2_waiting: self.m2_sent && self.sender.as_ref().is_some_and(|sender| !sender.is_finished()),
      handled: self.handled.lock().unwrap().messages.clone(),
    }
  }
}

impl Drop for RealStart {
  fn drop(&mut self) {
    if let Some(start) = self.start.take() {
      match start.send(()) {
        | Ok(()) | Err(_) => {},
      }
    }
    if let Some(release) = self.release.take() {
      match release.send(()) {
        | Ok(()) | Err(_) => {},
      }
    }
    drop(self.send_again.take());
    if let Some(sender) = self.sender.take() {
      drop(sender.join());
    }
    if let Some(starter) = self.starter.take() {
      drop(starter.join());
    }
  }
}

#[test]
fn immediate_routee_keeps_same_sender_order_during_startup_gather() {
  let mut real = RealStart::new(Start::ImmediateRoutee);
  real.send_m1_before_start();
  real.start_take_over();
  real.send_m2_during_start();
  real.start_run_and_release();
  assert_eq!(real.observe().handled, [1, 2]);
  assert!(real.handled.lock().unwrap().held_during_first, "the initial run lost startup admission");
}

#[derive(Deserialize)]
struct ModelFrame {
  s: Observed,
}

struct Compared {
  observed: Observed,
  watch: Option<Rc<RefCell<Watch>>>,
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> CoreResult<Self, D::Error> {
    let frame = ModelFrame::deserialize(deserializer)?;
    Ok(Self { observed: frame.s, watch: None })
  }
}

impl PartialEq for Compared {
  fn eq(&self, other: &Self) -> bool {
    let (model, real, watch) = match (&self.watch, &other.watch) {
      | (Some(watch), None) => (&other.observed, &self.observed, watch),
      | (None, Some(watch)) => (&self.observed, &other.observed, watch),
      | _ => return self.observed == other.observed,
    };
    let mut watch = watch.borrow_mut();
    if model != real && !watch.diverged {
      watch.diverged = true;
      let action = watch.action.clone();
      watch.found.push(Divergence { action, model: model.clone(), real: real.clone() });
    }
    true
  }
}

impl Debug for Compared {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    self.observed.fmt(f)
  }
}

struct ReplayDriver {
  path: Start,
  real: Option<RealStart>,
  watch: Rc<RefCell<Watch>>,
}

impl ReplayDriver {
  fn new(path: Start) -> Self {
    Self { path, real: None, watch: Rc::new(RefCell::new(Watch::default())) }
  }
}

impl ItfReplayDriver for ReplayDriver {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" | "initOvertakeDuringStart" => {
        self.real = Some(RealStart::new(self.path));
        let mut watch = self.watch.borrow_mut();
        watch.walks += 1;
        watch.diverged = false;
        watch.action = String::from(step.action_taken());
      },
      | action => {
        self.watch.borrow_mut().action = String::from(action);
        let real = self.real.as_mut().expect("init before step");
        match action {
          | "sendM1BeforeStart" => real.send_m1_before_start(),
          | "startTakeOver" => real.start_take_over(),
          | "sendM2DuringStart" => real.send_m2_during_start(),
          | "startRunAndRelease" => real.start_run_and_release(),
          | "idle" => {},
          | other => panic!("unexpected Quint action: {other}"),
        }
      },
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ReplayDriver {
  type State = Compared;

  fn config() -> DriverConfig {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ItfReplayDriver::step(self, step)
  }
}

impl State<ReplayDriver> for Compared {
  fn from_driver(driver: &ReplayDriver) -> Result<Self> {
    let real = driver.real.as_ref().expect("init before state");
    Ok(Self { observed: real.observe(), watch: Some(Rc::clone(&driver.watch)) })
  }
}

fn replay(spec: String, init: &str, path: Start, mode: ReplayMode) -> Watch {
  let driver = ReplayDriver::new(path);
  let watch = Rc::clone(&driver.watch);
  let config = Config {
    test_name: format!("calling_thread_start {init}"),
    gen_config: RunConfig {
      spec,
      main: Some(String::from(MAIN)),
      init: Some(String::from(init)),
      step: Some(String::from("step")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  {
    if mode == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
    } else {
      run_test(driver, config)
    }
  }
  .unwrap_or_else(|error| panic!("{init} replay failed: {error:#}"));
  Rc::into_inner(watch).expect("replay done").into_inner()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_start_order_matches_quint_spec() {
  check_start_order(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

fn check_start_order(mode: ReplayMode) {
  for path in [Start::DeferredChild, Start::ImmediateRoutee] {
    let watch = replay(String::from(SPEC), "init", path, mode);
    assert!(watch.walks >= 1, "expected at least 1 trace walk");
    assert!(watch.found.is_empty(), "{path:?} diverged from the model: {:?}", watch.found);
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_start_order_rejects_overtake_mutant() {
  reject_overtake(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

fn reject_overtake(mode: ReplayMode) {
  let spec = NegativeControlSpec::prepare("start-order", SPEC, BOUNDARY_SPEC);
  for path in [Start::DeferredChild, Start::ImmediateRoutee] {
    let watch = replay(spec.path_str(), "initOvertakeDuringStart", path, mode);
    assert!(watch.walks >= 1, "expected at least 1 mutant walk");
    assert!(!watch.found.is_empty(), "no mutant walk sent M2 during the start");
    let real =
      Observed { started: true, start_held: true, m1_sent: true, m2_sent: true, m2_waiting: true, handled: Vec::new() };
    let model =
      Observed { started: true, start_held: true, m1_sent: true, m2_sent: true, m2_waiting: false, handled: vec![2] };
    for divergence in &watch.found {
      assert_eq!(divergence.action, "sendM2DuringStart", "first divergence of a mutant walk: {divergence:?}");
      assert_eq!(divergence.model, model, "the mutant lets M2 overtake M1");
      assert_eq!(divergence.real, real, "the real mailbox keeps M2 waiting");
    }
  }
}

#[test]
fn calling_thread_start_order_matches_cached_walks() {
  check_start_order(ReplayMode::Cache);
}

#[test]
fn calling_thread_start_order_rejects_cached_overtake() {
  reject_overtake(ReplayMode::Cache);
}
