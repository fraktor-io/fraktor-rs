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
//! `crates/actor/kernel/specs/impl/calling_thread_queue_overflow_impl.qnt`
//! against the real [`CallingThreadQueue`] with a [`BoundedQueue`] for each
//! sending context (#2894, #2890).

use alloc::{
  borrow::ToOwned, boxed::Box, collections::BTreeSet, format, string::String, sync::Arc as AllocArc, vec::Vec,
};
use core::result::Result as CoreResult;
use core::sync::atomic::{AtomicI32, AtomicUsize, Ordering};
use core::{array, mem};
use std::cell::RefCell;
use std::env;
use std::io;
use std::rc::Rc;
use std::sync::Mutex as StdMutex;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::per_thread_queue_mbt_test::NegativeControlSpec;
use super::{calling_system, CallingThreadQueue};
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::dispatch::message_queue::{BoundedQueue, ClassifiedEnvelope, MessagePriority, MessageQueue};
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, SpinLockFactory};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/calling_thread_queue_overflow_impl.qnt";
const BOUNDARY_SPEC: &str = "../../crates/actor/kernel/specs/boundary/calling_thread_queue_overflow_boundary.qnt";
const MAIN: &str = "calling_thread_queue_overflow_impl";
const SEED: &str = "0x2894";
const SAMPLES: usize = 1500;
const STEPS: usize = 10;

/// A rank names the context whose queue classified an envelope last, and the
/// envelope: `context * RANK_BASE + id`.
const RANK_BASE: i32 = 10;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  sent: i32,
  q1: i32,
  q2: i32,
  q3: i32,
  overflow1: Vec<i32>,
  overflow2: Vec<i32>,
  classified: Vec<i32>,
  stale: BTreeSet<i32>,
  handed: i32,
  refused: i32,
}

impl Observed {
  fn line(&self, context: usize) -> Vec<i32> {
    let (queued, overflow) = match context {
      | 1 => (self.q1, self.overflow1.as_slice()),
      | 2 => (self.q2, self.overflow2.as_slice()),
      | _ => (self.q3, [].as_slice()),
    };
    let mut line: Vec<i32> = Some(queued).filter(|&id| id != 0).into_iter().collect();
    line.extend_from_slice(overflow);
    line
  }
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
  gathers_behind_overflow: usize,
  gathers_of_foreign_overflow: usize,
  gathers_of_two_lines: usize,
  sends_that_spill: usize,
  action: String,
  diverged: bool,
  found: Vec<Divergence>,
}

/// A real capacity-1 queue that ranks each envelope by its own context and
/// notes what it classified and what it holds.
struct RankedQueue {
  context: i32,
  inner: BoundedQueue,
  held: AllocArc<AtomicI32>,
  classified: AllocArc<StdMutex<Vec<i32>>>,
}

fn id_of(envelope: &Envelope) -> i32 {
  *envelope.message().downcast_ref::<i32>().expect("envelope id")
}

impl MessageQueue for RankedQueue {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    let id = id_of(&envelope);
    self.classified.lock().unwrap().push(id);
    ClassifiedEnvelope::new(envelope, MessagePriority::new(self.context * RANK_BASE + id))
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> CoreResult<(), Envelope> {
    let rank = envelope.priority().rank();
    self.inner.enqueue_classified(envelope)?;
    self.held.store(rank, Ordering::SeqCst);
    Ok(())
  }

  fn dequeue(&self) -> Option<Envelope> {
    let envelope = self.inner.dequeue();
    self.held.store(0, Ordering::SeqCst);
    envelope
  }

  fn has_messages(&self) -> bool {
    self.inner.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.inner.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.held.store(0, Ordering::SeqCst);
    self.inner.drain()
  }
}

struct Replay {
  system: ActorSystem,
  queue: CallingThreadQueue,
  context: AllocArc<AtomicUsize>,
  held: [AllocArc<AtomicI32>; 3],
  classified: AllocArc<StdMutex<Vec<i32>>>,
  last_classified: Vec<i32>,
  sent: i32,
  handed: i32,
  refused: i32,
}

impl Replay {
  fn new() -> Self {
    let context = AllocArc::new(AtomicUsize::new(1));
    let held: [AllocArc<AtomicI32>; 3] = array::from_fn(|_| AllocArc::new(AtomicI32::new(0)));
    let classified = AllocArc::new(StdMutex::new(Vec::new()));
    let (factory_context, factory_held, factory_classified) =
      (AllocArc::clone(&context), held.clone(), AllocArc::clone(&classified));
    let make_queue = move || -> Arc<dyn MessageQueue> {
      let own = factory_context.load(Ordering::SeqCst);
      Arc::from(Box::new(RankedQueue {
        context: i32::try_from(own).expect("small context key"),
        inner: BoundedQueue::new(1, &SpinLockFactory),
        held: AllocArc::clone(&factory_held[own - 1]),
        classified: AllocArc::clone(&factory_classified),
      }) as Box<dyn MessageQueue>)
    };
    let key = AllocArc::clone(&context);
    let queue = CallingThreadQueue::with_initial(
      make_queue(),
      Box::new(make_queue),
      Arc::from(Box::new(move || key.load(Ordering::SeqCst)) as Box<dyn Fn() -> usize + Send + Sync>),
      Box::new(|_| None),
      &SpinLockFactory,
    );
    Self {
      system: calling_system("CallingOverflowMbt"),
      queue,
      context,
      held,
      classified,
      last_classified: Vec::new(),
      sent: 0,
      handed: 0,
      refused: 0,
    }
  }

  fn send(&mut self) {
    self.sent += 1;
    let sender = self.system.dead_letters();
    let result = self.queue.enqueue(Envelope::new(sender.clone(), Message::new(self.sent), sender));
    self.refused = result.err().map_or(0, |refused| id_of(&refused));
  }

  fn dequeue(&mut self) {
    self.handed = self.queue.dequeue().map_or(0, |envelope| id_of(&envelope));
  }

  fn act(&mut self, action: &str) -> Result {
    let Some((name, context)) = action.split_at_checked(action.len() - 1) else {
      return Err(io::Error::other(format!("unexpected action `{action}`")).into());
    };
    let context = context.parse::<usize>().map_err(|_| io::Error::other(format!("unexpected action `{action}`")))?;
    self.context.store(context, Ordering::SeqCst);
    (self.handed, self.refused) = (0, 0);
    match name {
      | "send" => self.send(),
      | "dequeue" => self.dequeue(),
      | "gather" => self.queue.gather_other_threads(),
      | _ => return Err(io::Error::other(format!("unexpected action `{action}`")).into()),
    }
    self.last_classified = mem::take(&mut *self.classified.lock().unwrap());
    Ok(())
  }

  fn overflow_ranks(&self, context: usize) -> Vec<i32> {
    self.queue.overflow.with(|map| {
      map
        .get(&context)
        .into_iter()
        .flat_map(|held| held.iter())
        .map(|classified| classified.priority().rank())
        .collect()
    })
  }

  fn observed(&self) -> Observed {
    let [q1, q2, q3] = array::from_fn(|at| self.held[at].load(Ordering::SeqCst));
    let (overflow1, overflow2) = (self.overflow_ranks(1), self.overflow_ranks(2));
    assert!(self.overflow_ranks(3).is_empty(), "context 3 never gathers, so it has no overflow");
    let waiting = [(1, q1), (2, q2), (3, q3)]
      .into_iter()
      .chain(overflow1.iter().map(|&rank| (1, rank)))
      .chain(overflow2.iter().map(|&rank| (2, rank)));
    let stale =
      waiting.filter(|&(at, rank)| rank != 0 && rank / RANK_BASE != at).map(|(_, rank)| rank % RANK_BASE).collect();
    let ids = |ranks: Vec<i32>| ranks.into_iter().map(|rank| rank % RANK_BASE).collect();
    Observed {
      sent: self.sent,
      q1: q1 % RANK_BASE,
      q2: q2 % RANK_BASE,
      q3: q3 % RANK_BASE,
      overflow1: ids(overflow1),
      overflow2: ids(overflow2),
      classified: self.last_classified.clone(),
      stale,
      handed: self.handed,
      refused: self.refused,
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

struct OverflowDriver {
  replay: Option<Replay>,
  watch: Rc<RefCell<Watch>>,
}

impl State<OverflowDriver> for Watched {
  fn from_driver(driver: &OverflowDriver) -> Result<Self> {
    let state = driver.replay.as_ref().expect("replay initialized").observed();
    Ok(Self { state, watch: Some(Rc::clone(&driver.watch)) })
  }
}

fn count_situation(watch: &mut Watch, before: &Observed, action: &str) {
  let own_waits_in_overflow = |queued: i32, overflow: &[i32]| queued == 0 && !overflow.is_empty();
  let (own, other) = match action {
    | "send1" | "gather1" => ((before.q1, &before.overflow1), &before.overflow2),
    | "send2" | "gather2" => ((before.q2, &before.overflow2), &before.overflow1),
    | _ => return,
  };
  let behind_overflow = usize::from(own_waits_in_overflow(own.0, own.1));
  if action.starts_with("send") {
    watch.sends_that_spill += behind_overflow;
  } else {
    watch.gathers_behind_overflow += behind_overflow;
    watch.gathers_of_foreign_overflow += usize::from(!other.is_empty());
    watch.gathers_of_two_lines += usize::from(!other.is_empty() && before.q3 != 0);
  }
}

impl ReplayDriver for OverflowDriver {
  type State = Watched;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["s"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let mut watch = self.watch.borrow_mut();
    action.clone_into(&mut watch.action);
    if action.starts_with("init") {
      (watch.walks, watch.diverged) = (watch.walks + 1, false);
      self.replay = Some(Replay::new());
      return Ok(());
    }
    if watch.diverged || action == "idle" {
      return Ok(());
    }
    let replay = self.replay.as_mut().expect("replay initialized");
    count_situation(&mut watch, &replay.observed(), action);
    replay.act(action)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for OverflowDriver {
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
  let driver = OverflowDriver { replay: None, watch: Rc::clone(&watch) };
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
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{init} stopped the replay: {error:#}"));
  let watch = watch.take();
  assert!(watch.walks > 1, "{init} replayed {} walks", watch.walks);
  watch
}

fn replay_mutant(init: &str) -> Vec<Divergence> {
  let spec = NegativeControlSpec::prepare(init, SPEC, BOUNDARY_SPEC);
  let found = replay(spec.path_str(), init).found;
  assert!(!found.is_empty(), "the real queue must diverge from {init}");
  found
}

/// The context of a `gather1` or `gather2`, the only actions a mutant of the
/// gather may diverge at first.
fn gathering_context(divergence: &Divergence) -> usize {
  match divergence.action.as_str() {
    | "gather1" => 1,
    | "gather2" => 2,
    | other => panic!("expected the first divergence at a gather, not `{other}`: {divergence:#?}"),
  }
}

fn sorted(mut ids: Vec<i32>) -> Vec<i32> {
  ids.sort_unstable();
  ids
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_queue_overflow_matches_quint_spec() {
  let watch = replay(SPEC.to_owned(), "init");
  assert!(watch.found.is_empty(), "the real queue diverged from the model: {:#?}", watch.found);
  assert!(watch.gathers_behind_overflow > 0, "no walk gathered into an empty queue with waiting overflow");
  assert!(watch.gathers_of_foreign_overflow > 0, "no walk gathered the overflow of another context");
  assert!(watch.gathers_of_two_lines > 0, "no walk gathered overflow and a third context's envelope at once");
  assert!(watch.sends_that_spill > 0, "no walk sent into an empty queue with waiting overflow");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_queue_overflow_rejects_mutants() {
  for divergence in replay_mutant("initBypassOverflow") {
    let context = gathering_context(&divergence);
    let (model, real) = (divergence.model.line(context), divergence.real.line(context));
    assert_ne!(model, real, "BypassOverflow puts a gathered envelope before the overflow: {divergence:#?}");
    assert_eq!(sorted(model), sorted(real), "only the order may differ: {divergence:#?}");
    assert_eq!(divergence.model.classified, divergence.real.classified, "{divergence:#?}");
  }

  for divergence in replay_mutant("initReclassifyOnSpill") {
    assert!(matches!(divergence.action.as_str(), "send1" | "send2"), "{divergence:#?}");
    assert_eq!(divergence.real.classified, [divergence.real.sent], "a send classifies its own envelope only");
    assert_eq!(divergence.model.classified.len(), 2, "ReclassifyOnSpill classifies the spilled one too");
    assert_eq!(divergence.model.classified[0], divergence.real.sent, "{divergence:#?}");
  }

  for divergence in replay_mutant("initKeepForeignClassification") {
    let context = gathering_context(&divergence);
    assert_eq!(divergence.model.line(context), divergence.real.line(context), "{divergence:#?}");
    assert!(!divergence.model.stale.is_empty(), "the mutant keeps a foreign classification: {divergence:#?}");
    assert!(divergence.real.stale.is_empty(), "the real queue classifies for its own context: {divergence:#?}");
  }

  for divergence in replay_mutant("initSplitLines") {
    let context = gathering_context(&divergence);
    let (model, real) = (&divergence.model.classified, &divergence.real.classified);
    assert_ne!(model, real, "SplitLines takes a third context's envelope in between: {divergence:#?}");
    assert_eq!(sorted(model.clone()), sorted(real.clone()), "only the order may differ: {divergence:#?}");
    assert_ne!(divergence.model.line(context), divergence.real.line(context), "{divergence:#?}");
  }
}
