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

//! Replays random traces of `specs/interface/std_deadline_queue_contract.qnt` on the real
//! [`DeadlineQueue`], with one millisecond for each of the model's instants
//! (#2408).
//!
//! Every step of the model is one call that the timer makes under its lock, so
//! each is compared where it ends: how many reservations wait, which ran in
//! which order, how many pushes told the caller to wake the timer thread, and
//! until when that thread sleeps. A broken version of the model must differ
//! from the queue at its broken step, on what the breakage changes.

use std::cell::RefCell;
use std::env;
use std::rc::Rc;
use std::time::{Duration, Instant};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::Deserialize;

use crate::deadline_queue::{DeadlineKey, DeadlineQueue, Sleep, Turn};

const SPEC: &str = "specs/interface/std_deadline_queue_contract.qnt";
const SEED: &str = "0x2408";
const SAMPLES: usize = 200;
const STEPS: usize = 14;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  Awake,
  Timed,
  Forever,
}

#[derive(Clone, Debug, Deserialize)]
struct Observed {
  waiting: usize,
  ran: Vec<usize>,
  wakes: usize,
  phase: Phase,
  until: u64,
  /// Where the real queue's state notes how it first differs from the model.
  #[serde(skip)]
  first: Option<Rc<RefCell<Watch>>>,
}

/// The replay's current action, and its first difference from the model: the
/// action, the model's state and the real one.
#[derive(Debug, Default)]
struct Watch {
  action: String,
  difference: Option<(String, Observed, Observed)>,
}

impl Observed {
  fn same(&self, other: &Self) -> bool {
    (self.waiting, &self.ran, self.wakes, self.phase, self.until)
      == (other.waiting, &other.ran, other.wakes, other.phase, other.until)
  }
}

impl PartialEq for Observed {
  fn eq(&self, other: &Self) -> bool {
    let (model, real) = if self.first.is_none() { (self, other) } else { (other, self) };
    let same = model.same(real);
    if let Some(watch) = real.first.as_ref().filter(|_| !same) {
      let mut watch = watch.borrow_mut();
      let action = watch.action.clone();
      let unwatched = Self { first: None, ..real.clone() };
      watch.difference.get_or_insert((action, model.clone(), unwatched));
    }
    same
  }
}

struct QueueDriver {
  base: Instant,
  now: u64,
  queue: DeadlineQueue<usize>,
  keys: Vec<DeadlineKey>,
  ran: Vec<usize>,
  wakes: usize,
  watch: Rc<RefCell<Watch>>,
}

impl QueueDriver {
  fn new(watch: Rc<RefCell<Watch>>) -> Self {
    Self {
      base: Instant::now(),
      now: 0,
      queue: DeadlineQueue::new(),
      keys: Vec::new(),
      ran: Vec::new(),
      wakes: 0,
      watch,
    }
  }

  fn instant(&self, at: u64) -> Instant {
    self.base + Duration::from_millis(at)
  }

  fn turn(&mut self) {
    if let Turn::Run(order) = self.queue.turn(self.instant(self.now)) {
      self.ran.push(order);
    }
  }
}

fn pick(step: &dyn StepView, name: &str) -> u64 {
  let pick = step.nondet_pick(name).unwrap_or_else(|| panic!("{} picks no {name}", step.action_taken()));
  u64::deserialize(pick.clone()).expect("a pick that is a number")
}

impl ReplayDriver for QueueDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["s"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.watch.borrow_mut().action.clear();
    self.watch.borrow_mut().action.push_str(step.action_taken());
    match step.action_taken() {
      | "init" => *self = Self::new(Rc::clone(&self.watch)),
      | "push" | "pushWithoutWake" | "pushAlwaysWakes" => {
        let at = self.instant(self.now + pick(step, "delay"));
        let (key, wakes) = self.queue.push(at, self.keys.len());
        self.keys.push(key);
        self.wakes += usize::from(wakes);
      },
      | "cancel" | "cancelLeavesEntry" => {
        let order = usize::try_from(pick(step, "order"))?;
        let ran = self.ran.contains(&order);
        let cancelled = self.queue.cancel(self.keys[order]);
        assert!(cancelled.is_none_or(|decision| decision == order && !ran), "a cancel hands back its own decision");
      },
      | "runDue" | "fallAsleep" => self.turn(),
      | "pass" => self.now += 1,
      | other => panic!("unexpected queue action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for QueueDriver {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<QueueDriver> for Observed {
  fn from_driver(driver: &QueueDriver) -> Result<Self> {
    let (phase, until) = match driver.queue.sleep {
      | Sleep::Awake => (Phase::Awake, 0),
      | Sleep::Until(at) => (Phase::Timed, u64::try_from((at - driver.base).as_millis())?),
      | Sleep::Forever => (Phase::Forever, 0),
    };
    Ok(Self {
      waiting: driver.queue.waiting.len(),
      ran: driver.ran.clone(),
      wakes: driver.wakes,
      phase,
      until,
      first: Some(Rc::clone(&driver.watch)),
    })
  }
}

/// Replays traces of the model that take `step`, and returns the runner's
/// verdict with the first difference.
fn replay(step: &str) -> (Result, Option<(String, Observed, Observed)>) {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_string());
  let watch = Rc::new(RefCell::new(Watch::default()));
  let config = Config {
    test_name: format!("std_deadline_queue {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed,
    },
  };
  let verdict = {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, QueueDriver::new(Rc::clone(&watch)))
    } else {
      run_test(QueueDriver::new(Rc::clone(&watch)), config)
    }
  };
  let difference = watch.borrow_mut().difference.take();
  (verdict, difference)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_deadline_queue_follows_its_model() {
  let (verdict, difference) = replay("step");
  if let Err(error) = verdict {
    panic!("the queue leaves its model at {difference:?}: {error:#}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_deadline_queue_rejects_each_broken_model() {
  let rejected = |step: &str| replay(step).1.unwrap_or_else(|| panic!("the queue follows the broken {step}"));

  // A push that never wakes the thread lets it sleep past an earlier deadline.
  let (action, model, real) = rejected("stepWithoutWake");
  assert_eq!(action, "pushWithoutWake", "the breakage shows at its own step");
  assert_eq!(model.wakes + 1, real.wakes, "the real push wakes the thread");

  // A push that wakes a sleeping thread for a later deadline costs a wake.
  let (action, model, real) = rejected("stepAlwaysWakes");
  assert_eq!(action, "pushAlwaysWakes", "the breakage shows at its own step");
  assert_eq!(model.wakes, real.wakes + 1, "the real push leaves the thread asleep");

  // A cancel that forgets its reservation leaves it in the queue.
  let (action, model, real) = rejected("stepCancelLeavesEntry");
  assert_eq!(action, "cancelLeavesEntry", "the breakage shows at its own step");
  assert_eq!(model.waiting, real.waiting + 1, "the real cancel takes the reservation out");
}
