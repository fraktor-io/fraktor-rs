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

//! Model-based tests replaying
//! `crates/actor/kernel/specs/impl/calling_thread_per_thread_queue_impl.qnt`
//! against a real calling-thread [`Executor`] (#2613).

use alloc::{borrow::ToOwned, format, string::String, sync::Arc as AllocArc, vec::Vec};
use core::result::Result as CoreResult;
use core::sync::atomic::{AtomicI64, Ordering};
use core::time::Duration;
use std::cell::RefCell;
use std::env;
use std::io;
use std::rc::Rc;
use std::sync::{mpsc, Mutex as StdMutex};
use std::thread::{self, JoinHandle, ThreadId};
use std::time::Instant;

use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::{calling_system, CALLING_ID};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::mailbox::Mailbox;
use crate::kernel::message::Message;
use crate::kernel::tests::dilated;

const SPEC: &str = "../../crates/actor/kernel/specs/impl/calling_thread_per_thread_queue_impl.qnt";
const MAIN: &str = "calling_thread_per_thread_queue_impl";
const SEED: &str = "0x2613";
const SAMPLES: usize = 30;
const STEPS: usize = 5;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  suspended: bool,
  t1_running: bool,
  t2_waiting: bool,
  t2_returned_early: bool,
  q1: i64,
  q2: i64,
  handled_by_t1: i64,
  handled_by_t2: i64,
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
  concurrent_walks: usize,
  resume_walks: usize,
  action: String,
  diverged: bool,
  found: Vec<Divergence>,
}

struct HoldMsg {
  hold: bool,
}

struct MbtActor {
  t1_id: AllocArc<StdMutex<Option<ThreadId>>>,
  entered_hold: mpsc::Sender<()>,
  release_hold: AllocArc<StdMutex<mpsc::Receiver<()>>>,
  handled_by_t1: AllocArc<AtomicI64>,
  handled_by_t2: AllocArc<AtomicI64>,
}

impl Actor for MbtActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> CoreResult<(), ActorError> {
    let msg = message.downcast_ref::<HoldMsg>().expect("HoldMsg");
    if msg.hold {
      self.entered_hold.send(()).unwrap();
      self.release_hold.lock().unwrap().recv_timeout(dilated(Duration::from_secs(5))).expect("release hold");
    }
    let tid = thread::current().id();
    if *self.t1_id.lock().unwrap() == Some(tid) {
      self.handled_by_t1.fetch_add(1, Ordering::SeqCst);
    } else {
      self.handled_by_t2.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
  }
}

struct Replay {
  system: ActorSystem,
  actor: ActorRef,
  t1_id: AllocArc<StdMutex<Option<ThreadId>>>,
  entered_rx: mpsc::Receiver<()>,
  release_tx: mpsc::Sender<()>,
  handled_by_t1: AllocArc<AtomicI64>,
  handled_by_t2: AllocArc<AtomicI64>,
  t1_handle: Option<JoinHandle<()>>,
  t2_handle: Option<JoinHandle<()>>,
  t2_done_rx: Option<mpsc::Receiver<()>>,
  suspended: bool,
  t1_running: bool,
  t2_waiting: bool,
  t2_returned_early: bool,
  q1: i64,
  q2: i64,
}

impl Replay {
  fn new() -> Self {
    let mut system = calling_system("CallingPerThreadMbt");
    let t1_id = AllocArc::new(StdMutex::new(Some(thread::current().id())));
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = AllocArc::new(StdMutex::new(release_rx));
    let handled_by_t1 = AllocArc::new(AtomicI64::new(0));
    let handled_by_t2 = AllocArc::new(AtomicI64::new(0));
    let (t1_ref, h1, h2) = (AllocArc::clone(&t1_id), AllocArc::clone(&handled_by_t1), AllocArc::clone(&handled_by_t2));
    let actor = system.actor_of(
      Props::new(move || MbtActor {
        t1_id: AllocArc::clone(&t1_ref),
        entered_hold: entered_tx.clone(),
        release_hold: AllocArc::clone(&release_rx),
        handled_by_t1: AllocArc::clone(&h1),
        handled_by_t2: AllocArc::clone(&h2),
      })
      .with_dispatcher(CALLING_ID),
    );
    system.run_until_idle();
    Self {
      system,
      actor,
      t1_id,
      entered_rx,
      release_tx,
      handled_by_t1,
      handled_by_t2,
      t1_handle: None,
      t2_handle: None,
      t2_done_rx: None,
      suspended: false,
      t1_running: false,
      t2_waiting: false,
      t2_returned_early: false,
      q1: 0,
      q2: 0,
    }
  }

  fn t1_start_send(&mut self) {
    let actor = self.actor.clone();
    let no_sender = self.system.dead_letters();
    let t1_id = AllocArc::clone(&self.t1_id);
    let handle = thread::spawn(move || {
      *t1_id.lock().unwrap() = Some(thread::current().id());
      actor.tell(HoldMsg { hold: true }, no_sender);
    });
    self.entered_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("t1 entered receive");
    self.t1_handle = Some(handle);
    self.t1_running = true;
    self.q1 += 1;
  }

  fn t2_send_while_t1_runs(&mut self) {
    let mailbox = self.actor.mailbox_endpoint().expect("mailbox");
    let before_enqueued = mailbox.number_of_messages();
    let actor = self.actor.clone();
    let no_sender = self.system.dead_letters();
    let (done_tx, done_rx) = mpsc::channel();
    let handle = thread::spawn(move || {
      actor.tell(HoldMsg { hold: false }, no_sender);
      let _ = done_tx.send(());
    });
    let deadline = Instant::now() + dilated(Duration::from_secs(5));
    let mut returned_early = false;
    while mailbox.number_of_messages() <= before_enqueued && Instant::now() < deadline {
      if done_rx.try_recv().is_ok() {
        returned_early = true;
        break;
      }
      thread::sleep(dilated(Duration::from_millis(1)));
    }
    if !returned_early {
      assert!(
        mailbox.number_of_messages() > before_enqueued,
        "thread 2 did not enqueue before checking whether it waits"
      );
      returned_early = done_rx.recv_timeout(dilated(Duration::from_millis(50))).is_ok();
    }
    self.t2_handle = Some(handle);
    self.t2_done_rx = Some(done_rx);
    if returned_early {
      self.t2_returned_early = true;
      self.q1 += 1;
    } else {
      self.t2_waiting = true;
      self.q2 += 1;
    }
  }

  fn t1_finish(&mut self) {
    self.release_tx.send(()).unwrap();
    if let Some(handle) = self.t1_handle.take() {
      handle.join().unwrap();
    }
    if let Some(rx) = self.t2_done_rx.take() {
      let _ = rx.recv_timeout(dilated(Duration::from_secs(5)));
    }
    if let Some(handle) = self.t2_handle.take() {
      handle.join().unwrap();
    }
    self.t1_running = false;
    self.t2_waiting = false;
    self.q1 = 0;
    self.q2 = 0;
  }

  fn suspend_actor(&mut self) {
    let mailbox = self.actor.mailbox_endpoint().expect("mailbox");
    assert!(mailbox.suspend());
    self.suspended = true;
  }

  fn send_while_suspended(&mut self, which: i64) {
    let actor = self.actor.clone();
    let no_sender = self.system.dead_letters();
    if which == 1 {
      *self.t1_id.lock().unwrap() = Some(thread::current().id());
      actor.tell(HoldMsg { hold: false }, no_sender);
      self.q1 += 1;
    } else {
      thread::spawn(move || actor.tell(HoldMsg { hold: false }, no_sender)).join().unwrap();
      self.q2 += 1;
    }
  }

  fn resume_on_t1(&mut self) {
    *self.t1_id.lock().unwrap() = Some(thread::current().id());
    let mailbox = self.actor.mailbox_endpoint().expect("mailbox");
    assert!(mailbox.resume());
    let _ = Mailbox::schedule(mailbox);
    self.suspended = false;
    self.q1 = 0;
    self.q2 = 0;
  }

  fn observed(&self) -> Observed {
    Observed {
      suspended: self.suspended,
      t1_running: self.t1_running,
      t2_waiting: self.t2_waiting,
      t2_returned_early: self.t2_returned_early,
      q1: self.q1,
      q2: self.q2,
      handled_by_t1: self.handled_by_t1.load(Ordering::SeqCst),
      handled_by_t2: self.handled_by_t2.load(Ordering::SeqCst),
    }
  }
}

impl Drop for Replay {
  fn drop(&mut self) {
    if self.t1_running {
      let _ = self.release_tx.send(());
    }
    if let Some(handle) = self.t1_handle.take() {
      let _ = handle.join();
    }
    if let Some(handle) = self.t2_handle.take() {
      let _ = handle.join();
    }
  }
}

#[derive(Debug)]
struct Watched {
  state: Observed,
  watch: Option<Rc<RefCell<Watch>>>,
}

impl<'de> Deserialize<'de> for Watched {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> CoreResult<Self, D::Error> {
    Ok(Self { state: Observed::deserialize(deserializer)?, watch: None })
  }
}

impl PartialEq for Watched {
  fn eq(&self, other: &Self) -> bool {
    let (model, real) = if self.watch.is_none() { (self, other) } else { (other, self) };
    let Some(watch) = &real.watch else { return model.state == real.state };
    let mut watch = watch.borrow_mut();
    if !watch.diverged && model.state != real.state {
      watch.diverged = true;
      let action = watch.action.clone();
      watch.found.push(Divergence { action, model: model.state.clone(), real: real.state.clone() });
    }
    true
  }
}

struct PerThreadDriver {
  replay: Option<Replay>,
  watch: Rc<RefCell<Watch>>,
}

impl State<PerThreadDriver> for Watched {
  fn from_driver(driver: &PerThreadDriver) -> Result<Self> {
    let state = driver.replay.as_ref().expect("replay initialized").observed();
    Ok(Self { state, watch: Some(Rc::clone(&driver.watch)) })
  }
}

impl Driver for PerThreadDriver {
  type State = Watched;

  fn step(&mut self, step: &Step) -> Result {
    let action = step.action_taken.as_str();
    let mut watch = self.watch.borrow_mut();
    action.clone_into(&mut watch.action);
    if action == "init" || action == "initOneSharedQueue" {
      (watch.walks, watch.diverged) = (watch.walks + 1, false);
      self.replay = Some(Replay::new());
      return Ok(());
    }
    if watch.diverged {
      return Ok(());
    }
    let replay = self.replay.as_mut().expect("replay initialized");
    match action {
      | "t1StartSend" => {
        replay.t1_start_send();
        Ok(())
      },
      | "t2SendWhileT1Runs" => {
        replay.t2_send_while_t1_runs();
        watch.concurrent_walks += 1;
        Ok(())
      },
      | "t1Finish" => {
        replay.t1_finish();
        Ok(())
      },
      | "suspendActor" => {
        replay.suspend_actor();
        Ok(())
      },
      | "sendWhileSuspendedT1" => {
        replay.send_while_suspended(1);
        Ok(())
      },
      | "sendWhileSuspendedT2" => {
        replay.send_while_suspended(2);
        Ok(())
      },
      | "resumeOnT1" => {
        replay.resume_on_t1();
        watch.resume_walks += 1;
        Ok(())
      },
      | "idle" => Ok(()),
      | other => Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
  }

  fn config() -> DriverConfig {
    DriverConfig { state: &["s"], ..DriverConfig::default() }
  }
}

fn replay(init: &str) -> Watch {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let watch = Rc::new(RefCell::new(Watch::default()));
  let driver = PerThreadDriver { replay: None, watch: Rc::clone(&watch) };
  let config = Config {
    test_name: init.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: Some(MAIN.to_owned()),
      init: Some(init.to_owned()),
      step: Some(String::from("step")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed,
    },
  };
  run_test(driver, config).unwrap_or_else(|error| panic!("{init} stopped the replay: {error:#}"));
  let watch = watch.take();
  assert!(watch.walks > 1, "{init} replayed {} walks", watch.walks);
  watch
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_per_thread_queue_matches_quint_spec() {
  let watch = replay("init");
  assert!(watch.found.is_empty(), "real calling-thread mailbox diverged from model: {:#?}", watch.found);
  assert!(watch.concurrent_walks > 0, "no walk exercised concurrent second-thread send");
  assert!(watch.resume_walks > 0, "no walk exercised suspended resume gathering");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_per_thread_queue_rejects_one_shared_queue_mutant() {
  let watch = replay("initOneSharedQueue");
  assert!(!watch.found.is_empty(), "real calling-thread mailbox must diverge from OneSharedQueue mutant");
  let first = &watch.found[0];
  assert_eq!(first.action, "t2SendWhileT1Runs");
  assert!(first.model.t2_returned_early, "mutant expects t2 to return early: {first:#?}");
  assert!(!first.real.t2_returned_early, "real mailbox makes t2 wait for ctdLock: {first:#?}");
  assert!(first.real.t2_waiting, "real mailbox keeps t2 waiting until t1 finishes: {first:#?}");
}
