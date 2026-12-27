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

//! Replays `crates/actor/kernel/specs/boundary/pool_routee_refusal_boundary.qnt` on a real
//! [`Executor`]: the head of a pool asks for one more routee while it runs, while it waits for
//! its routees to end, and after its end (#3040).
//!
//! | spec | the system |
//! |---|---|
//! | `askForRoutee` | `spawn_pool_routee`, the call of a resize and of `AdjustPoolSize` |
//! | `beginToEnd` | the head or the whole system is told to end, and runs until the head has handled its `Terminate` |
//! | `end` | everything that is left runs |
//!
//! The answer is what leaves the call, so a refusal that unwinds is not one that is returned.

use alloc::{
  format,
  rc::Rc,
  string::{String, ToString},
};
use std::cell::Cell;
use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as MbtResult, State, Step};
use serde::Deserialize;

use super::*;
use crate::kernel::actor::actor_path::RootActorPath;
use crate::kernel::routing::router_config::{PoolKind, RouterConfig};
use crate::kernel::tests::{assert_all_rejected, pick_enum, rejected_as_named};

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/pool_routee_refusal_boundary.qnt";
const SEED: &str = "0x3040";
const SAMPLES: usize = 60;
const STEPS: usize = 7;

/// What is told to end.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Ending {
  HeadEnds,
  SystemEnds,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Head {
  Running,
  Terminating,
  Terminated,
}

/// What the last call for a routee gave since the head last changed.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Answer {
  NotAsked,
  Made,
  Refused,
  Unwound,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  ending: Ending,
  head: Head,
  routees: usize,
  system_ended: bool,
  answer: Answer,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
struct Seen {
  state: Observed,
}

/// A pool of one routee, whose head asks for more.
struct Pool {
  executor: Executor,
  head: ActorRef,
  ending: Ending,
  answer: Answer,
}

impl Pool {
  fn new(ending: Ending) -> Self {
    let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "PoolRouteeRefusal")));
    let executor = Executor::new(root, Arc::new(ChannelBoundary::new()));
    let pool = Props::empty().with_router(RouterConfig::new(PoolKind::RoundRobin, 1));
    let head = executor.try_spawn_user(pool, Some("pool")).expect("the pool starts");
    executor.run_until_idle();
    Self { executor, head, ending, answer: Answer::NotAsked }
  }

  fn ask_for_routee(&mut self) -> MbtResult {
    let asked = catch_unwind(AssertUnwindSafe(|| self.executor.spawn_pool_routee(&self.head, Props::empty())));
    self.answer = match asked {
      | Ok(Ok(_)) => Answer::Made,
      | Ok(Err(ActorCreationError::Spawn(ActorSpawnError::Terminating))) => Answer::Refused,
      | Ok(Err(other)) => return Err(io::Error::other(format!("refused for another reason: {other:?}")).into()),
      | Err(_) => Answer::Unwound,
    };
    if self.head() == Head::Running {
      self.executor.run_until_idle();
    }
    Ok(())
  }

  /// Stops as soon as the head waits for its routees, which have not run yet.
  fn begin_to_end(&mut self) -> MbtResult {
    match self.ending {
      | Ending::HeadEnds => self.executor.stop(&self.head),
      | Ending::SystemEnds => self.executor.begin_termination(),
    }
    while self.head() == Head::Running {
      let task = ManualExecutor::pop(&self.executor.manual);
      run_popped_task(&self.executor, task.ok_or_else(|| io::Error::other("the head never handles `Terminate`"))?);
    }
    self.answer = Answer::NotAsked;
    Ok(())
  }

  fn end(&mut self) {
    self.executor.run_until_idle();
    self.answer = Answer::NotAsked;
  }

  fn head(&self) -> Head {
    if self.executor.is_actor_terminated(&self.head) {
      Head::Terminated
    } else if self.executor.is_terminating(&self.head) {
      Head::Terminating
    } else {
      Head::Running
    }
  }
}

#[derive(Default)]
struct PoolDriver {
  pool: Option<Pool>,
  /// How often a walk asked while the head waited and after its end, for each [`Ending`].
  refused: Rc<Cell<[[usize; 2]; 2]>>,
}

impl State<PoolDriver> for Seen {
  fn from_driver(driver: &PoolDriver) -> MbtResult<Self> {
    let pool = driver.pool.as_ref().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    let state = Observed {
      ending: pool.ending,
      head: pool.head(),
      routees: pool.head.children().len(),
      system_ended: pool.executor.is_terminated(),
      answer: pool.answer,
    };
    Ok(Self { state })
  }
}

impl ReplayDriver for PoolDriver {
  type State = Seen;

  fn step(&mut self, step: &dyn StepView) -> MbtResult {
    let action = step.action_taken();
    if action == "init" {
      self.pool = Some(Pool::new(pick_enum(step, "ending")?));
      return Ok(());
    }
    let pool = self.pool.as_mut().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    match action {
      | "askForRoutee" | "mutantRefusalUnwinds" => {
        let head = pool.head();
        if head != Head::Running {
          let mut refused = self.refused.get();
          refused[pool.ending as usize][usize::from(head == Head::Terminated)] += 1;
          self.refused.set(refused);
        }
        pool.ask_for_routee()
      },
      | "beginToEnd" => pool.begin_to_end(),
      | "end" => {
        pool.end();
        Ok(())
      },
      | other => Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
  }

  fn observe_state(&self) -> MbtResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for PoolDriver {
  type State = Seen;

  fn step(&mut self, step: &Step) -> MbtResult {
    ReplayDriver::step(self, step)
  }
}

/// Plays the walks of the model that take `step`.
fn replay<D>(step: &str, driver: D, mode: ReplayMode) -> MbtResult
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let gen_config = RunConfig {
    spec: SPEC.to_string(),
    main: Some(String::from("pool_routee_refusal_boundary")),
    init: Some(String::from("init")),
    step: Some(step.to_string()),
    max_samples: Some(SAMPLES),
    max_steps: Some(STEPS),
    seed: SEED.to_string(),
  };
  let config = Config { test_name: format!("pool_routee_refusal {step}"), gen_config };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

fn matches_the_model(mode: ReplayMode) {
  let driver = PoolDriver::default();
  let refused = Rc::clone(&driver.refused);
  let outcome = replay("step", driver, mode);
  assert!(outcome.is_ok(), "the system leaves the model: {:#}", outcome.unwrap_err());
  let refused = refused.get();
  assert!(refused.iter().flatten().all(|asked| *asked > 0), "every refusal is walked: {refused:?}");
}

/// In the model the refusal unwinds, as it did before #3040. The system returns it at that
/// action, and differs in nothing else.
fn rejects_each_mutant(mode: ReplayMode) {
  let differs: fn(&Seen, &Seen) -> bool = |model, system| {
    let returned = Observed { answer: Answer::Refused, ..model.state };
    model.state.answer == Answer::Unwound && system.state == returned
  };
  let mutant = "mutantRefusalUnwinds";
  assert_all_rejected([rejected_as_named(mutant, PoolDriver::default(), Some(mutant), differs, |driver| {
    replay("mutantStepRefusalUnwinds", driver, mode)
  })]);
}

#[test]
fn pool_routee_refusal_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn pool_routee_refusal_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn pool_routee_refusal_matches_quint_spec() {
  matches_the_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn pool_routee_refusal_rejects_each_mutant() {
  rejects_each_mutant(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}
