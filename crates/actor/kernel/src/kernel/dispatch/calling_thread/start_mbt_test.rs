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
//! `crates/actor/kernel/specs/impl/calling_thread_start_impl.qnt` against the
//! mailbox of a real calling-thread actor (#2613).
//!
//! One thread of the replay starts the actor, as its parent does, with the
//! calls of `SharedTables::point_child`. Every other step runs on a thread of
//! its own. The replay reads all it compares from the mailbox, from the actor,
//! and from the thread that starts it.

use alloc::{borrow::ToOwned, boxed::Box, format, string::String, sync::Arc as AllocArc, vec::Vec};
use core::mem;
use core::result::Result as CoreResult;
use core::sync::atomic::{AtomicI64, Ordering};
use core::time::Duration;
use std::cell::RefCell;
use std::env;
use std::io;
use std::rc::Rc;
use std::sync::{mpsc, OnceLock};
use std::thread::{self, JoinHandle, ThreadId};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::per_thread_queue_mbt_test::NegativeControlSpec;
use super::{calling_system, CALLING_ID};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::calling_thread::ManualTask;
use crate::kernel::dispatch::mailbox::{Mailbox, MailboxRun};
use crate::kernel::executor::ActorCell;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::dilated;

const SPEC: &str = "../../crates/actor/kernel/specs/impl/calling_thread_start_impl.qnt";
const BOUNDARY_SPEC: &str = "../../crates/actor/kernel/specs/boundary/calling_thread_start_boundary.qnt";
const MAIN: &str = "calling_thread_start_impl";
const SEED: &str = "0x2658";
const SAMPLES: usize = 100;
const STEPS: usize = 8;
const LIMIT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  started: bool,
  create_waits: bool,
  starter_waits: bool,
  starter_done: bool,
  waiting: i64,
  handled_by_starter: i64,
  handled_by_other: i64,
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
  taken_over_walks: usize,
  action: String,
  diverged: bool,
  found: Vec<Divergence>,
}

#[derive(Default)]
struct Handled {
  starter: OnceLock<ThreadId>,
  by_starter: AtomicI64,
  by_other: AtomicI64,
}

struct Recorder(AllocArc<Handled>);

impl Actor for Recorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> CoreResult<(), ActorError> {
    let on_starter = self.0.starter.get() == Some(&thread::current().id());
    let count = if on_starter { &self.0.by_starter } else { &self.0.by_other };
    count.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// The thread that starts the actor. It does the jobs it gets in order and
/// reports the end of each.
struct Starter {
  jobs: Option<mpsc::Sender<Box<dyn FnOnce() + Send>>>,
  ends: mpsc::Receiver<()>,
  thread: Option<JoinHandle<()>>,
}

impl Starter {
  fn new() -> Self {
    let (jobs, queue) = mpsc::channel::<Box<dyn FnOnce() + Send>>();
    let (end, ends) = mpsc::channel();
    let thread = thread::spawn(move || {
      for job in queue {
        job();
        end.send(()).expect("the replay waits for the end of the job");
      }
    });
    Self { jobs: Some(jobs), ends, thread: Some(thread) }
  }

  fn begin(&self, job: impl FnOnce() + Send + 'static) {
    let jobs = self.jobs.as_ref().expect("the starter still runs");
    jobs.send(Box::new(job)).expect("the starter takes the job");
  }

  fn ends_within(&self, limit: Duration) -> bool {
    self.ends.recv_timeout(dilated(limit)).is_ok()
  }
}

impl Drop for Starter {
  fn drop(&mut self) {
    self.jobs = None;
    if let Some(thread) = self.thread.take() {
      thread.join().expect("the starter ends");
    }
  }
}

struct Replay {
  run: Option<MailboxRun<ActorCell>>,
  starter: Starter,
  starter_waits: bool,
  starter_done: bool,
  handled: AllocArc<Handled>,
  actor: ActorRef,
  system: ActorSystem,
}

impl Replay {
  fn new() -> Self {
    let mut system = calling_system("CallingThreadStartMbt");
    let handled = AllocArc::new(Handled::default());
    let shared = AllocArc::clone(&handled);
    let props = Props::new(move || Recorder(AllocArc::clone(&shared))).with_dispatcher(CALLING_ID);
    let actor = system.actor_of(props);
    let starter = Starter::new();
    Self { run: None, starter, starter_waits: false, starter_done: false, handled, actor, system }
  }

  fn mailbox(&self) -> &Arc<Mailbox<ActorCell>> {
    self.actor.mailbox_endpoint().expect("the actor has a mailbox")
  }

  fn on_other_thread<R: Send + 'static>(work: impl FnOnce() -> R + Send + 'static) -> R {
    thread::spawn(work).join().expect("the other thread does its step")
  }

  fn other_sends(&self) {
    let (actor, sender) = (self.actor.clone(), self.system.dead_letters());
    Self::on_other_thread(move || actor.tell("early", sender));
  }

  fn starter_points(&self) {
    let (mailbox, handled) = (Arc::clone(self.mailbox()), AllocArc::clone(&self.handled));
    self.starter.begin(move || {
      handled.starter.set(thread::current().id()).expect("one thread starts the actor");
      let failed = mailbox.build_unstarted_queue(|_| panic!("the queue takes every message"), || {}, |_| {});
      assert!(failed.is_none(), "the queue is built");
      assert!(mailbox.point(), "the actor has not started before");
    });
    assert!(self.starter.ends_within(LIMIT), "the starter puts `Create` on the list");
  }

  fn other_reserves(&mut self) {
    let mailbox = Arc::clone(self.mailbox());
    self.run = Self::on_other_thread(move || Mailbox::try_schedule(&mailbox));
    assert!(self.run.is_some(), "the other thread wins the run for `Create`");
  }

  fn starter_attaches(&mut self) {
    let mailbox = Arc::clone(self.mailbox());
    self.starter.begin(move || assert!(Mailbox::attach(&mailbox), "no executor refuses the actor"));
    let limit = if self.run.is_some() { Duration::from_millis(20) } else { LIMIT };
    self.starter_done = self.starter.ends_within(limit);
    self.starter_waits = !self.starter_done;
  }

  fn other_runs_create(&mut self) {
    let (mailbox, run) = (Arc::clone(self.mailbox()), self.run.take().expect("the other thread has the run"));
    assert!(Self::on_other_thread(move || mailbox.hand_over(ManualTask::Run(run))));
    if mem::take(&mut self.starter_waits) {
      self.starter_done = self.starter.ends_within(LIMIT);
      self.starter_waits = !self.starter_done;
    }
  }

  fn observed(&self) -> Observed {
    let mailbox = self.mailbox();
    Observed {
      started: mailbox.is_started(),
      create_waits: mailbox.has_system_messages(),
      starter_waits: self.starter_waits,
      starter_done: self.starter_done,
      waiting: i64::try_from(mailbox.number_of_messages()).expect("a small count"),
      handled_by_starter: self.handled.by_starter.load(Ordering::SeqCst),
      handled_by_other: self.handled.by_other.load(Ordering::SeqCst),
    }
  }
}

impl Drop for Replay {
  /// A walk may end while the starter waits for the run of the other thread.
  fn drop(&mut self) {
    if self.run.is_some() {
      self.other_runs_create();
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

struct StartDriver {
  replay: Option<Replay>,
  watch: Rc<RefCell<Watch>>,
}

impl State<StartDriver> for Watched {
  fn from_driver(driver: &StartDriver) -> Result<Self> {
    let state = driver.replay.as_ref().expect("replay initialized").observed();
    Ok(Self { state, watch: Some(Rc::clone(&driver.watch)) })
  }
}

impl ReplayDriver for StartDriver {
  type State = Watched;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["s"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let mut watch = self.watch.borrow_mut();
    action.clone_into(&mut watch.action);
    if matches!(action, "init" | "initCreateOnly") {
      (watch.walks, watch.diverged) = (watch.walks + 1, false);
      self.replay = Some(Replay::new());
      return Ok(());
    }
    if watch.diverged {
      return Ok(());
    }
    let replay = self.replay.as_mut().expect("replay initialized");
    match action {
      | "otherSends" => replay.other_sends(),
      | "starterPoints" => replay.starter_points(),
      | "otherReserves" => replay.other_reserves(),
      | "starterAttaches" => replay.starter_attaches(),
      | "otherRunsCreate" => {
        let taken_over = replay.starter_waits && replay.mailbox().has_messages();
        watch.taken_over_walks += usize::from(taken_over);
        replay.other_runs_create();
      },
      | "idle" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for StartDriver {
  type State = Watched;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn replay(spec: String, init: &str) -> Watch {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let watch = Rc::new(RefCell::new(Watch::default()));
  let driver = StartDriver { replay: None, watch: Rc::clone(&watch) };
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
  assert!(watch.taken_over_walks > 0, "{init}: no waiting starter held a message when `Create` was handled");
  watch
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_start_matches_quint_spec() {
  let watch = replay(SPEC.to_owned(), "init");
  assert!(watch.found.is_empty(), "the real calling-thread start diverged from the model: {:#?}", watch.found);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_start_rejects_create_only_mutant() {
  let spec = NegativeControlSpec::prepare("start", SPEC, BOUNDARY_SPEC);
  let watch = replay(spec.path_str(), "initCreateOnly");
  assert!(!watch.found.is_empty(), "the real starter handles what the mutant leaves behind");
  for found in &watch.found {
    let left = found.model.waiting;
    assert_eq!(found.action, "otherRunsCreate", "{found:#?}");
    assert!(found.model.starter_done, "both starters go on: {found:#?}");
    assert!(left > 0, "the mutant leaves messages behind: {found:#?}");
    let handled_by_starter = found.model.handled_by_starter + left;
    let real = Observed { waiting: 0, handled_by_starter, ..found.model.clone() };
    assert_eq!(found.real, real, "the real starter has handled them itself, and nothing else differs");
  }
}
