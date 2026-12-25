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

use alloc::{boxed::Box, string::String, sync::Arc as AllocArc, vec::Vec};
use core::time::Duration;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::{mpsc, Mutex as StdMutex};
use std::thread::{self, JoinHandle};

use fraktor_actor_kernel_domain::actor::Address;
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result, State, Step};
use serde::Deserialize;

use super::CallingThreadQueue;
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::{next_actor_ref, ActorRef};
use crate::kernel::dispatch::calling_thread::{CallingThreadRunner, ManualExecutor};
use crate::kernel::dispatch::mailbox::{Mailbox, MailboxCell, MailboxRun, Next, RunOutcome};
use crate::kernel::dispatch::message_queue::{ClassifiedEnvelope, MessageQueue, UnboundedQueue};
use crate::kernel::dispatch::{RunLimits, SystemMessage};
use crate::kernel::executor::NoOpBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, SpinLockFactory};
use crate::kernel::tests::dilated;

const SPEC: &str = "../../crates/actor/kernel/specs/impl/calling_thread_start_order_impl.qnt";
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

struct GateQueue {
  inner: CallingThreadQueue,
  gathered: AllocArc<StdMutex<Option<mpsc::Sender<()>>>>,
  release: AllocArc<StdMutex<Option<mpsc::Receiver<()>>>>,
}

impl MessageQueue for GateQueue {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    self.inner.classify(envelope)
  }
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> core::result::Result<(), Envelope> {
    self.inner.enqueue_classified(envelope)
  }
  fn dequeue(&self) -> Option<Envelope> {
    self.inner.dequeue()
  }
  fn has_messages(&self) -> bool {
    self.inner.has_messages()
  }
  fn has_own_messages(&self) -> bool {
    self.inner.has_own_messages()
  }
  fn gather_other_threads(&self) {
    self.inner.gather_other_threads();
    if let Some(tx) = self.gathered.lock().unwrap().take() {
      let _ = tx.send(());
    }
    if let Some(rx) = self.release.lock().unwrap().take() {
      let _ = rx.recv_timeout(dilated(Duration::from_secs(5)));
    }
  }
  fn calling_context_key(&self) -> usize {
    self.inner.calling_context_key()
  }
  fn is_calling_context_admitted(&self, context: usize) -> bool {
    self.inner.is_calling_context_admitted(context)
  }
  fn enter_calling_admission(&self, context: usize) {
    self.inner.enter_calling_admission(context);
  }
  fn leave_calling_admission(&self, context: usize) {
    self.inner.leave_calling_admission(context);
  }
  fn number_of_messages(&self) -> usize {
    self.inner.number_of_messages()
  }
  fn drain(&self) -> Vec<Envelope> {
    self.inner.drain()
  }
  fn closes_on_drain(&self) -> bool {
    self.inner.closes_on_drain()
  }
  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> core::result::Result<(), Vec<Envelope>> {
    self.inner.enqueue_first(envelopes)
  }
}

struct RecordingCell {
  handled: AllocArc<StdMutex<Vec<i64>>>,
}

impl MailboxCell for RecordingCell {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, envelope: Envelope) -> Next {
    let value = *envelope.message().downcast_ref::<i64>().expect("i64 payload");
    self.handled.lock().unwrap().push(value);
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
}

struct RealStart {
  _executor: Arc<ManualExecutor<RecordingCell>>,
  mailbox: Arc<Mailbox<RecordingCell>>,
  actor: ActorRef,
  handled: AllocArc<StdMutex<Vec<i64>>>,
  gathered_rx: Option<mpsc::Receiver<()>>,
  release_tx: Option<mpsc::Sender<()>>,
  starter: Option<JoinHandle<()>>,
  sender_m2: Option<JoinHandle<()>>,
  m1_sent: bool,
  m2_sent: bool,
  m2_waiting: bool,
  start_held: bool,
}

impl RealStart {
  fn new() -> Self {
    let handled = AllocArc::new(StdMutex::new(Vec::new()));
    let executor: Arc<ManualExecutor<RecordingCell>> = Arc::new(ManualExecutor::new(1, None, &SpinLockFactory));
    let ctx_key = Arc::new(|| fraktor_actor_port::execution_context_id().unwrap_or(0));
    let ctx_key_runner = Arc::clone(&ctx_key);
    executor.install_calling_thread(CallingThreadRunner::new(move |run: MailboxRun<RecordingCell>| {
      let mailbox = Arc::clone(run.mailbox());
      let key = (ctx_key_runner)();
      while !mailbox.ctd_lock.try_acquire(key) {
        mailbox.ctd_lock.wait_for_release(key);
      }
      let mut current = run;
      loop {
        match current.run(&mut (), None).outcome {
          | RunOutcome::Again(next) => current = next,
          | RunOutcome::Idle => break,
        }
      }
      mailbox.ctd_lock.release(key);
      None
    }));

    let (gathered_tx, gathered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let make_unbounded = || -> Arc<dyn MessageQueue> {
      Arc::from(Box::new(UnboundedQueue::new(&SpinLockFactory)) as Box<dyn MessageQueue>)
    };
    let inner_queue = CallingThreadQueue::with_initial(
      make_unbounded(),
      Box::new(make_unbounded),
      Arc::from(Box::new(move || (ctx_key)()) as Box<dyn Fn() -> usize + Send + Sync>),
      &SpinLockFactory,
    );
    let queue: Arc<dyn MessageQueue> = Arc::new(GateQueue {
      inner: inner_queue,
      gathered: AllocArc::new(StdMutex::new(Some(gathered_tx))),
      release: AllocArc::new(StdMutex::new(Some(release_rx))),
    });
    let mailbox = Arc::new(
      Mailbox::for_actor(queue, RunLimits::calling_thread(), Arc::downgrade(&executor), Arc::new(|_| {}))
        .with_deferred_start(true),
    );
    mailbox.put_back_cell(Box::new(RecordingCell { handled: AllocArc::clone(&handled) }));
    let root = RootActorPath::new(Address::new("fraktor", "ctd-start-mbt"));
    let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(NoOpBoundary));

    Self {
      _executor: executor,
      mailbox,
      actor,
      handled,
      gathered_rx: Some(gathered_rx),
      release_tx: Some(release_tx),
      starter: None,
      sender_m2: None,
      m1_sent: false,
      m2_sent: false,
      m2_waiting: false,
      start_held: false,
    }
  }

  fn send_m1_before_start(&mut self) {
    let mailbox = Arc::clone(&self.mailbox);
    let actor = self.actor.clone();
    thread::spawn(move || {
      let envelope = Envelope::new(actor.clone(), Message::new(1_i64), actor);
      assert!(Mailbox::send(&mailbox, envelope).is_ok());
    })
    .join()
    .unwrap();
    self.m1_sent = true;
  }

  fn start_take_over(&mut self) {
    let mailbox = Arc::clone(&self.mailbox);
    self.starter = Some(thread::spawn(move || {
      assert!(Mailbox::point_and_enqueue_create(&mailbox));
    }));
    self
      .gathered_rx
      .take()
      .expect("gathered receiver")
      .recv_timeout(dilated(Duration::from_secs(5)))
      .expect("starter gathered M1");
    self.start_held = true;
  }

  fn send_m2_during_start(&mut self) {
    let mailbox = Arc::clone(&self.mailbox);
    let actor = self.actor.clone();
    let (entered_tx, entered_rx) = mpsc::channel();
    self.sender_m2 = Some(thread::spawn(move || {
      let _ = entered_tx.send(());
      let envelope = Envelope::new(actor.clone(), Message::new(2_i64), actor);
      assert!(Mailbox::send(&mailbox, envelope).is_ok());
    }));
    entered_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("M2 thread started");
    thread::sleep(dilated(Duration::from_millis(20)));
    self.m2_sent = true;
    self.m2_waiting = !self.handled.lock().unwrap().contains(&2);
  }

  fn start_run_and_release(&mut self) {
    if let Some(tx) = self.release_tx.take() {
      let _ = tx.send(());
    }
    if let Some(starter) = self.starter.take() {
      starter.join().unwrap();
    }
    if let Some(sender) = self.sender_m2.take() {
      sender.join().unwrap();
    }
    self.start_held = false;
    self.m2_waiting = false;
  }

  fn observe(&self) -> Observed {
    Observed {
      started: self.mailbox.is_started(),
      start_held: self.start_held,
      m1_sent: self.m1_sent,
      m2_sent: self.m2_sent,
      m2_waiting: self.m2_waiting,
      handled: self.handled.lock().unwrap().clone(),
    }
  }
}

impl Drop for RealStart {
  fn drop(&mut self) {
    if let Some(tx) = self.release_tx.take() {
      let _ = tx.send(());
    }
    if let Some(starter) = self.starter.take() {
      let _ = starter.join();
    }
    if let Some(sender) = self.sender_m2.take() {
      let _ = sender.join();
    }
  }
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
  fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> core::result::Result<Self, D::Error> {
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

impl core::fmt::Debug for Compared {
  fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
    self.observed.fmt(f)
  }
}

struct ReplayDriver {
  real: Option<RealStart>,
  watch: Rc<RefCell<Watch>>,
}

impl ReplayDriver {
  fn new() -> Self {
    Self { real: None, watch: Rc::new(RefCell::new(Watch::default())) }
  }
}

impl Driver for ReplayDriver {
  type State = Compared;

  fn config() -> DriverConfig {
    DriverConfig::default()
  }

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" | "initOvertakeDuringStart" => {
        self.real = Some(RealStart::new());
        let mut watch = self.watch.borrow_mut();
        watch.walks += 1;
        watch.diverged = false;
        watch.action = step.action_taken.clone();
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
}

impl State<ReplayDriver> for Compared {
  fn from_driver(driver: &ReplayDriver) -> Result<Self> {
    let real = driver.real.as_ref().expect("init before state");
    Ok(Self { observed: real.observe(), watch: Some(Rc::clone(&driver.watch)) })
  }
}

fn replay(init: &str) -> Watch {
  let driver = ReplayDriver::new();
  let watch = Rc::clone(&driver.watch);
  let config = Config {
    test_name: alloc::format!("calling_thread_start {init}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(String::from(MAIN)),
      init: Some(String::from(init)),
      step: Some(String::from("step")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  run_test(driver, config).unwrap_or_else(|error| panic!("{init} replay failed: {error:#}"));
  Rc::into_inner(watch).expect("replay done").into_inner()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_start_order_matches_quint_spec() {
  let watch = replay("init");
  assert!(watch.walks >= 1, "expected at least 1 trace walk");
  assert!(watch.found.is_empty(), "Fixed model diverged from real mailbox: {:?}", watch.found);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_start_order_rejects_overtake_mutant() {
  let watch = replay("initOvertakeDuringStart");
  assert!(watch.walks >= 1, "expected at least 1 mutant walk");
  assert!(
    watch.found.iter().any(|d| d.action == "startTakeOver" && !d.model.start_held && d.real.start_held),
    "OvertakeDuringStart mutant must diverge on startTakeOver (startHeld): {:?}",
    watch.found
  );
}
