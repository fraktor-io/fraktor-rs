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

//! Replays `calling_thread_queue_sweep_impl.qnt` on a real [`CallingThreadQueue`] (#2882).
//!
//! Every walk starts with 14 live contexts, two short of the first sweep. A context
//! registers with its first message, which is taken at once. After every step the
//! replay compares the contexts that are live and those that have departed among the
//! registered ones, and how many queues the sweeps of registrations looked at: a sweep
//! asks the host once for each queue.

use alloc::{borrow::ToOwned, format, string::String, sync::Arc as AllocArc, vec, vec::Vec};
use core::result::Result as CoreResult;
use core::sync::atomic::Ordering;
use core::{fmt, mem};
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::{calling_system, queue_of_contexts, registered_contexts, send_number, take_numbers, unbounded_queue};
use super::{CallingThreadQueue, Contexts};
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::dispatch::message_queue::MessageQueue;

const SPEC: &str = "../../crates/actor/kernel/specs/impl/calling_thread_queue_sweep_impl.qnt";
const MAIN: &str = "calling_thread_queue_sweep_impl";
const SEED: &str = "0x2";
const SAMPLES: usize = 40;
const STEPS: usize = 60;

/// The context that made the mailbox. It gathers and never departs.
const OWNER: usize = 0;
/// The live contexts at the start of a walk.
const LIVE: usize = 14;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Seen {
  looks: i64,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Observed {
  live: i64,
  departed: i64,
  seen: Seen,
}

struct World {
  system: ActorSystem,
  queue: CallingThreadQueue,
  contexts: AllocArc<Contexts>,
  live: Vec<usize>,
  next: usize,
  looks: usize,
}

impl World {
  fn new() -> Self {
    let (queue, contexts) = queue_of_contexts(unbounded_queue);
    let system = calling_system("CallingSweepMbt");
    let mut world = Self { system, queue, contexts, live: vec![OWNER], next: OWNER + 1, looks: 0 };
    (1..LIVE).for_each(|_| world.register());
    world
  }

  fn asked(&self) -> usize {
    self.contexts.asked.load(Ordering::SeqCst)
  }

  fn register(&mut self) {
    let (context, before) = (self.next, self.asked());
    self.next += 1;
    self.contexts.switch_to(context);
    send_number(&self.queue, &self.system.dead_letters(), context);
    self.looks += self.asked() - before;
    assert_eq!(take_numbers(&self.queue), [context]);
    self.live.push(context);
  }

  fn apply(&mut self, action: &str) -> Result {
    match action {
      | "register" | "mutantRegisterAtPowersOfTwo" | "mutantRegisterKeepsTheCount" => self.register(),
      | "depart" => {
        let context = self.live.pop().filter(|&context| context != OWNER).expect("a live context beside the owner");
        self.contexts.end(context);
      },
      | "gather" => {
        self.contexts.switch_to(OWNER);
        self.queue.gather_other_threads();
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observed(&self) -> Observed {
    let (live, departed): (Vec<usize>, Vec<usize>) =
      registered_contexts(&self.queue).into_iter().partition(|context| self.live.contains(context));
    Observed { live: live.len() as i64, departed: departed.len() as i64, seen: Seen { looks: self.looks as i64 } }
  }
}

/// The first state of a walk in which the model and the queue differ.
#[derive(Debug)]
struct Divergence {
  action: String,
  model: Observed,
  real: Observed,
}

#[derive(Default)]
struct Walks {
  current: Option<World>,
  started: usize,
  action: String,
  compared: BTreeSet<String>,
  /// The most looks in one walk.
  most_looks: i64,
  divergences: Vec<Divergence>,
}

impl Walks {
  fn apply(&mut self, action: &str) -> Result {
    action.clone_into(&mut self.action);
    if action == "start" {
      self.started += 1;
      self.current = Some(World::new());
      return Ok(());
    }
    self.current.as_mut().map_or(Ok(()), |world| world.apply(action))
  }

  fn compare(&mut self, model: Observed) {
    let Some(world) = &self.current else { return };
    let real = world.observed();
    self.most_looks = self.most_looks.max(real.seen.looks);
    self.compared.insert(self.action.clone());
    if real != model {
      self.current = None;
      self.divergences.push(Divergence { action: mem::take(&mut self.action), model, real });
    }
  }
}

/// The state of the model, or the walks that compare themselves with it.
enum Compared {
  Model(Observed),
  Walks(Rc<RefCell<Walks>>),
}

impl fmt::Debug for Compared {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Model(model) => model.fmt(f),
      | Self::Walks(walks) => walks.borrow().divergences.fmt(f),
    }
  }
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> CoreResult<Self, D::Error> {
    #[derive(Deserialize)]
    struct Vars {
      state: Observed,
    }
    Vars::deserialize(deserializer).map(|vars| Self::Model(vars.state))
  }
}

impl PartialEq for Compared {
  /// Notes a divergence and lets the replay go on with the next walk.
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Model(model), Self::Walks(walks)) | (Self::Walks(walks), Self::Model(model)) => {
        walks.borrow_mut().compare(*model);
        true
      },
      | _ => false,
    }
  }
}

struct SweepDriver(Rc<RefCell<Walks>>);

impl State<SweepDriver> for Compared {
  fn from_driver(driver: &SweepDriver) -> Result<Self> {
    Ok(Self::Walks(Rc::clone(&driver.0)))
  }
}

impl ReplayDriver for SweepDriver {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.0.borrow_mut().apply(step.action_taken())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SweepDriver {
  type State = Compared;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the model that take `step`.
fn replay(step: &str) -> Walks {
  let walks = Rc::new(RefCell::new(Walks::default()));
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(MAIN.to_owned()),
      init: Some("start".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let driver = SweepDriver(Rc::clone(&walks));
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let walks = walks.take();
  assert_eq!(walks.started, SAMPLES, "{step}: every walk is replayed");
  walks
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_queue_sweep_matches_quint_spec() {
  let walks = replay("step");
  assert!(walks.divergences.is_empty(), "the queue left the model: {:#?}", walks.divergences);
  assert_eq!(walks.compared.into_iter().collect::<Vec<_>>(), ["depart", "gather", "register", "start"]);
  assert!(walks.most_looks > 0, "a walk registers enough contexts for a sweep");
}

/// The walks of a broken rule leave the real queue at a registration, where the model
/// has looked at another number of queues. Gives whether the model swept there and the
/// real queue did not.
fn leaves_at_a_registration(step: &str, action: &str) -> Vec<bool> {
  let divergences = replay(step).divergences;
  assert!(!divergences.is_empty(), "the queue must leave {step}");
  let sweeps_alone = |Divergence { action: found, model, real }: Divergence| {
    assert_eq!(found, action, "the step at which the queue leaves {step}");
    assert_ne!(model.seen.looks, real.seen.looks, "{action} differs by its looks: {model:?}, {real:?}");
    model.seen.looks > real.seen.looks
  };
  divergences.into_iter().map(sweeps_alone).collect()
}

/// Both broken rules sweep again before the new queues have paid for it.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_queue_sweep_rejects_each_mutant() {
  let at_powers_of_two = leaves_at_a_registration("mutantStepAtPowersOfTwo", "mutantRegisterAtPowersOfTwo");
  assert!(at_powers_of_two.contains(&true), "a walk returns to 16 queues with few new ones");
  let keeps_the_count = leaves_at_a_registration("mutantStepKeepsTheCount", "mutantRegisterKeepsTheCount");
  assert!(keeps_the_count.iter().all(|&sweeps_alone| sweeps_alone), "the kept count only adds sweeps");
}
