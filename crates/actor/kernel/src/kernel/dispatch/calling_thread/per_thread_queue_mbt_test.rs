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
use std::fs;
use std::io::{self, ErrorKind};
use std::path::PathBuf;
use std::process;
use std::rc::Rc;
use std::sync::{mpsc, Mutex as StdMutex};
use std::thread::{self, JoinHandle, ThreadId};
use std::time::Instant;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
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
const BOUNDARY_SPEC: &str = "../../crates/actor/kernel/specs/boundary/calling_thread_per_thread_queue_boundary.qnt";
const MAIN: &str = "calling_thread_per_thread_queue_impl";
const SEED: &str = "0x2613";
const SAMPLES: usize = 30;
const STEPS: usize = 6;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  suspended: bool,
  t1_running: bool,
  t2_waiting: bool,
  t2_returned_early: bool,
  waiter_registered: bool,
  waiter_notified: bool,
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
  wakeup_walks: usize,
  resume_walks: usize,
  action: String,
  diverged: bool,
  found: Vec<Divergence>,
}

enum HoldKind {
  None,
  T1,
  T2,
}

struct HoldMsg {
  hold: HoldKind,
}

struct MbtActor {
  t1_id: AllocArc<StdMutex<Option<ThreadId>>>,
  t1_entered: mpsc::Sender<()>,
  t1_release: AllocArc<StdMutex<mpsc::Receiver<()>>>,
  t2_entered: mpsc::Sender<()>,
  t2_release: AllocArc<StdMutex<mpsc::Receiver<()>>>,
  handled_by_t1: AllocArc<AtomicI64>,
  handled_by_t2: AllocArc<AtomicI64>,
}

impl Actor for MbtActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> CoreResult<(), ActorError> {
    let msg = message.downcast_ref::<HoldMsg>().expect("HoldMsg");
    match msg.hold {
      | HoldKind::None => {},
      | HoldKind::T1 => {
        self.t1_entered.send(()).unwrap();
        self.t1_release.lock().unwrap().recv_timeout(dilated(Duration::from_secs(5))).expect("release t1 hold");
      },
      | HoldKind::T2 => {
        self.t2_entered.send(()).unwrap();
        self.t2_release.lock().unwrap().recv_timeout(dilated(Duration::from_secs(5))).expect("release t2 hold");
      },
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
  t1_entered_rx: mpsc::Receiver<()>,
  t1_release_tx: mpsc::Sender<()>,
  t2_entered_rx: mpsc::Receiver<()>,
  t2_release_tx: mpsc::Sender<()>,
  handled_by_t1: AllocArc<AtomicI64>,
  handled_by_t2: AllocArc<AtomicI64>,
  t1_handle: Option<JoinHandle<()>>,
  t2_handle: Option<JoinHandle<()>>,
  t2_done_rx: Option<mpsc::Receiver<()>>,
  suspended: bool,
  t1_running: bool,
  t2_waiting: bool,
  t2_returned_early: bool,
  waiter_registered: bool,
  waiter_notified: bool,
  q1: i64,
  q2: i64,
}

impl Replay {
  fn new() -> Self {
    let mut system = calling_system("CallingPerThreadMbt");
    let t1_id = AllocArc::new(StdMutex::new(Some(thread::current().id())));
    let (t1_entered_tx, t1_entered_rx) = mpsc::channel();
    let (t1_release_tx, t1_release_rx) = mpsc::channel();
    let t1_release_rx = AllocArc::new(StdMutex::new(t1_release_rx));
    let (t2_entered_tx, t2_entered_rx) = mpsc::channel();
    let (t2_release_tx, t2_release_rx) = mpsc::channel();
    let t2_release_rx = AllocArc::new(StdMutex::new(t2_release_rx));
    let handled_by_t1 = AllocArc::new(AtomicI64::new(0));
    let handled_by_t2 = AllocArc::new(AtomicI64::new(0));
    let (t1_ref, h1, h2) = (AllocArc::clone(&t1_id), AllocArc::clone(&handled_by_t1), AllocArc::clone(&handled_by_t2));
    let actor = system.actor_of(
      Props::new(move || MbtActor {
        t1_id: AllocArc::clone(&t1_ref),
        t1_entered: t1_entered_tx.clone(),
        t1_release: AllocArc::clone(&t1_release_rx),
        t2_entered: t2_entered_tx.clone(),
        t2_release: AllocArc::clone(&t2_release_rx),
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
      t1_entered_rx,
      t1_release_tx,
      t2_entered_rx,
      t2_release_tx,
      handled_by_t1,
      handled_by_t2,
      t1_handle: None,
      t2_handle: None,
      t2_done_rx: None,
      suspended: false,
      t1_running: false,
      t2_waiting: false,
      t2_returned_early: false,
      waiter_registered: false,
      waiter_notified: false,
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
      actor.tell(HoldMsg { hold: HoldKind::T1 }, no_sender);
    });
    self.t1_entered_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("t1 entered receive");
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
      actor.tell(HoldMsg { hold: HoldKind::T2 }, no_sender);
      let _ = done_tx.send(());
    });
    let deadline = Instant::now() + dilated(Duration::from_secs(5));
    let mut returned_early = false;
    while (mailbox.number_of_messages() <= before_enqueued || !mailbox.ctd_lock.has_waiters.load(Ordering::SeqCst))
      && Instant::now() < deadline
    {
      if done_rx.try_recv().is_ok() {
        returned_early = true;
        break;
      }
      thread::sleep(dilated(Duration::from_millis(1)));
    }
    let signal_registered = mailbox.ctd_lock.has_waiters.load(Ordering::SeqCst);
    if !returned_early {
      assert!(
        mailbox.number_of_messages() > before_enqueued,
        "thread 2 did not enqueue before checking whether it waits"
      );
      returned_early = done_rx.recv_timeout(dilated(Duration::from_millis(20))).is_ok();
    }
    self.t2_handle = Some(handle);
    self.t2_done_rx = Some(done_rx);
    if returned_early {
      self.t2_returned_early = true;
      self.q1 += 1;
    } else {
      self.t2_waiting = true;
      self.waiter_registered = signal_registered;
      self.q2 += 1;
    }
  }

  fn t1_release(&mut self) {
    let mailbox = self.actor.mailbox_endpoint().expect("mailbox");
    self.t1_release_tx.send(()).unwrap();
    if let Some(handle) = self.t1_handle.take() {
      handle.join().unwrap();
    }
    self.t1_running = false;
    self.q1 = 0;
    if self.t2_waiting {
      let t2_woke = self.t2_entered_rx.recv_timeout(dilated(Duration::from_secs(5))).is_ok();
      let still_registered = mailbox.ctd_lock.has_waiters.load(Ordering::SeqCst);
      self.waiter_registered = still_registered;
      self.waiter_notified = t2_woke && !still_registered;
    }
  }

  fn t2_wake_and_process(&mut self) {
    self.t2_release_tx.send(()).unwrap();
    if let Some(rx) = self.t2_done_rx.take() {
      let _ = rx.recv_timeout(dilated(Duration::from_secs(5)));
    }
    if let Some(handle) = self.t2_handle.take() {
      handle.join().unwrap();
    }
    self.t2_waiting = false;
    self.waiter_notified = false;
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
      actor.tell(HoldMsg { hold: HoldKind::None }, no_sender);
      self.q1 += 1;
    } else {
      thread::spawn(move || actor.tell(HoldMsg { hold: HoldKind::None }, no_sender)).join().unwrap();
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
      waiter_registered: self.waiter_registered,
      waiter_notified: self.waiter_notified,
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
      let _ = self.t1_release_tx.send(());
    }
    if self.t2_waiting {
      let _ = self.t2_release_tx.send(());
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

impl ReplayDriver for PerThreadDriver {
  type State = Watched;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["s"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let mut watch = self.watch.borrow_mut();
    action.clone_into(&mut watch.action);
    if matches!(action, "init" | "initOneSharedQueue" | "initSpinOnly" | "initLostNotification") {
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
      | "t1Release" => {
        replay.t1_release();
        Ok(())
      },
      | "t2WakeAndProcess" => {
        replay.t2_wake_and_process();
        watch.wakeup_walks += 1;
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

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for PerThreadDriver {
  type State = Watched;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Temporary copy of a spec and its boundary, with `invariant contractKept =` rewritten to
/// `val contractKept =` so negative-control mutants can generate traces that
/// violate the contract and verify the real calling-thread mailbox rejects them
/// at the expected diverging state under Quint 0.35+.
pub(super) struct NegativeControlSpec {
  dir: PathBuf,
  spec_path: PathBuf,
}

fn file_name(path: &str) -> &str {
  path.rsplit('/').next().expect("a path names a file")
}

impl NegativeControlSpec {
  pub(super) fn prepare(label: &str, spec: &str, boundary: &str) -> Self {
    let base = env::temp_dir();
    let pid = process::id();
    let mut attempt = 0_u32;
    let dir = loop {
      let candidate = base.join(format!("fraktor-ctd-queue-neg-{label}-{pid}-{attempt}"));
      match fs::create_dir(&candidate) {
        | Ok(()) => break candidate,
        | Err(err) if err.kind() == ErrorKind::AlreadyExists => attempt += 1,
        | Err(err) => panic!("create temp dir {}: {err}", candidate.display()),
      }
    };
    let source = fs::read_to_string(spec).expect("read the calling-thread spec");
    fs::copy(boundary, dir.join(file_name(boundary))).expect("copy the calling-thread boundary spec");
    let spec_path = dir.join(file_name(spec));
    let relaxed = source.replace("../boundary/", "./").replace("invariant contractKept =", "val contractKept =");
    fs::write(&spec_path, relaxed).expect("write negative control spec copy");
    Self { dir, spec_path }
  }

  pub(super) fn path_str(&self) -> String {
    self.spec_path.to_str().expect("UTF-8 temp spec path").to_owned()
  }
}

impl Drop for NegativeControlSpec {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.dir));
  }
}

fn replay_with_spec(spec: String, init: &str) -> Watch {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let watch = Rc::new(RefCell::new(Watch::default()));
  let driver = PerThreadDriver { replay: None, watch: Rc::clone(&watch) };
  let config = Config {
    test_name: init.to_owned(),
    gen_config: RunConfig {
      spec,
      main: Some(MAIN.to_owned()),
      init: Some(init.to_owned()),
      step: Some(String::from("step")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed,
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
    } else {
      run_test(driver, config)
    }
  }
  .unwrap_or_else(|error| panic!("{init} stopped the replay: {error:#}"));
  let watch = watch.take();
  assert!(watch.walks > 1, "{init} replayed {} walks", watch.walks);
  watch
}

fn replay(init: &str) -> Watch {
  replay_with_spec(SPEC.to_owned(), init)
}

fn replay_mutant(init: &str) -> Watch {
  let neg_spec = NegativeControlSpec::prepare(init, SPEC, BOUNDARY_SPEC);
  replay_with_spec(neg_spec.path_str(), init)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_per_thread_queue_matches_quint_spec() {
  let watch = replay("init");
  assert!(watch.found.is_empty(), "real calling-thread mailbox diverged from model: {:#?}", watch.found);
  assert!(watch.concurrent_walks > 0, "no walk exercised concurrent second-thread send");
  assert!(watch.wakeup_walks > 0, "no walk exercised completion-signal wakeup and second-thread drain");
  assert!(watch.resume_walks > 0, "no walk exercised suspended resume gathering");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_per_thread_queue_rejects_one_shared_queue_mutant() {
  let one_shared = replay_mutant("initOneSharedQueue");
  assert!(!one_shared.found.is_empty(), "real calling-thread mailbox must diverge from OneSharedQueue mutant");
  let first = &one_shared.found[0];
  assert_eq!(first.action, "t2SendWhileT1Runs");
  assert!(first.model.t2_returned_early, "mutant expects t2 to return early: {first:#?}");
  assert!(!first.real.t2_returned_early, "real mailbox makes t2 wait for ctdLock: {first:#?}");
  assert!(first.real.t2_waiting, "real mailbox keeps t2 waiting until t1 finishes: {first:#?}");

  let spin_only = replay_mutant("initSpinOnly");
  assert!(!spin_only.found.is_empty(), "real signal-capable host must diverge from SpinOnly mutant");
  let spin_div = &spin_only.found[0];
  assert_eq!(spin_div.action, "t2SendWhileT1Runs");
  assert!(!spin_div.model.waiter_registered, "SpinOnly mutant skips CompletionSignal registration: {spin_div:#?}");
  assert!(spin_div.real.waiter_registered, "real host registered a CompletionSignal waiter: {spin_div:#?}");

  let lost_notify = replay_mutant("initLostNotification");
  assert!(!lost_notify.found.is_empty(), "real signal-capable host must diverge from LostNotification mutant");
  let lost_div = &lost_notify.found[0];
  assert_eq!(lost_div.action, "t1Release");
  assert!(!lost_div.model.waiter_notified, "LostNotification mutant drops wakeup notification: {lost_div:#?}");
  assert!(lost_div.real.waiter_notified, "real host notified and woke thread 2 on t1Release: {lost_div:#?}");
}
