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

//! Replays `crates/actor/kernel/specs/boundary/calling_context_sentinel_boundary.qnt` on the
//! mailbox of a real calling-thread actor. Its senders run on a host that answers
//! `Some(usize::MAX)` when it is asked for the calling context, and its boundary names the two
//! contexts (#2456).
//!
//! | spec | the mailbox |
//! |---|---|
//! | `firstSends`, `secondSends` | `ActorRef::tell` while the mailbox is suspended |
//! | `firstTakes`, `secondTakes` | `dequeue` of the actor's queue |

use alloc::{
  format,
  rc::Rc,
  string::{String, ToString},
};
use core::cell::Cell;
use std::io;

use fraktor_actor_port::execution_host;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as MbtResult, State, Step};
use serde::Deserialize;

use super::*;
use crate::kernel::tests::{assert_all_rejected, rejected_as_named, spawn_on_a_host_that_answers_usize_max};

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/calling_context_sentinel_boundary.qnt";
const SEED: &str = "0x2456";
const SAMPLES: usize = 60;
const STEPS: usize = 8;

const FIRST: usize = 1;
const SECOND: usize = 2;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Taken {
  NoTake,
  OfFirst,
  OfSecond,
  Nothing,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Taker {
  Nobody,
  First,
  Second,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  of_first: usize,
  of_second: usize,
  taker: Taker,
  taken: Taken,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
struct Seen {
  state: Observed,
}

/// A suspended calling-thread actor. Each message is the name of the context that sent it.
struct Contexts {
  system: ActorSystem,
  actor: ActorRef,
  named: Arc<AtomicUsize>,
  taker: Taker,
  taken: Taken,
}

impl Contexts {
  fn new() -> MbtResult<Self> {
    let named = Arc::new(AtomicUsize::new(FIRST));
    let names = Arc::clone(&named);
    let (system, actor) = on_the_host(move || suspended_calling_actor(names))?;
    Ok(Self { system, actor, named, taker: Taker::Nobody, taken: Taken::NoTake })
  }

  fn send(&self, context: usize) -> MbtResult {
    self.named.store(context, Ordering::SeqCst);
    let (actor, no_sender) = (self.actor.clone(), self.system.dead_letters());
    on_the_host(move || actor.tell(context, no_sender))
  }

  fn take(&mut self, context: usize) -> MbtResult {
    self.named.store(context, Ordering::SeqCst);
    let actor = self.actor.clone();
    let taken = on_the_host(move || {
      let mailbox = actor.mailbox_endpoint().expect("an actor has a mailbox");
      let queue = mailbox.unstarted_queue().expect("an attached actor");
      queue.dequeue().map(number)
    })?;
    self.taker = if context == FIRST { Taker::First } else { Taker::Second };
    self.taken = match taken {
      | None => Taken::Nothing,
      | Some(FIRST) => Taken::OfFirst,
      | Some(_) => Taken::OfSecond,
    };
    Ok(())
  }
}

/// Runs `body` to its end on a thread of the host of the model.
fn on_the_host<T: Send + 'static>(body: impl FnOnce() -> T + Send + 'static) -> MbtResult<T> {
  let thread = spawn_on_a_host_that_answers_usize_max(move || {
    assert_eq!(execution_host().context_id(), Some(usize::MAX), "the caller runs on the host of the model");
    body()
  });
  thread.join().map_err(|_| io::Error::other("a caller panics").into())
}

#[derive(Default)]
struct ContextsDriver {
  contexts: Option<Contexts>,
  /// How many messages of each context wait by the count of the driver.
  waiting: [usize; 2],
  /// How often a context took nothing while a message of the other one waited.
  left_to_the_other: Rc<Cell<usize>>,
}

impl ContextsDriver {
  fn take(&mut self, context: usize) -> MbtResult {
    let contexts = self.contexts.as_mut().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    contexts.take(context)?;
    match contexts.taken {
      | Taken::OfFirst => self.waiting[0] -= 1,
      | Taken::OfSecond => self.waiting[1] -= 1,
      | Taken::Nothing if self.waiting != [0, 0] => self.left_to_the_other.set(self.left_to_the_other.get() + 1),
      | Taken::Nothing | Taken::NoTake => {},
    }
    Ok(())
  }

  fn send(&mut self, context: usize) -> MbtResult {
    let contexts = self.contexts.as_ref().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    self.waiting[context - FIRST] += 1;
    contexts.send(context)
  }
}

impl State<ContextsDriver> for Seen {
  fn from_driver(driver: &ContextsDriver) -> MbtResult<Self> {
    let contexts = driver.contexts.as_ref().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    let mailbox = contexts.actor.mailbox_endpoint().ok_or_else(|| io::Error::other("an actor has a mailbox"))?;
    let [of_first, of_second] = driver.waiting;
    if mailbox.number_of_messages() != of_first + of_second {
      return Err(io::Error::other("the mailbox lost a message or has one too many").into());
    }
    Ok(Self { state: Observed { of_first, of_second, taker: contexts.taker, taken: contexts.taken } })
  }
}

impl ReplayDriver for ContextsDriver {
  type State = Seen;

  fn step(&mut self, step: &dyn StepView) -> MbtResult {
    match step.action_taken() {
      | "init" => {
        self.contexts = Some(Contexts::new()?);
        self.waiting = [0, 0];
        Ok(())
      },
      | "firstSends" => self.send(FIRST),
      | "secondSends" => self.send(SECOND),
      | "firstTakes" => self.take(FIRST),
      | "secondTakes" | "mutantSecondTakesOfFirst" => self.take(SECOND),
      | other => Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
  }

  fn observe_state(&self) -> MbtResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ContextsDriver {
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
    main: Some(String::from("calling_context_sentinel_boundary")),
    init: Some(String::from("init")),
    step: Some(step.to_string()),
    max_samples: Some(SAMPLES),
    max_steps: Some(STEPS),
    seed: SEED.to_string(),
  };
  let config = Config { test_name: format!("calling_context_sentinel {step}"), gen_config };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

fn matches_the_model(mode: ReplayMode) {
  let driver = ContextsDriver::default();
  let left_to_the_other = Rc::clone(&driver.left_to_the_other);
  let outcome = replay("step", driver, mode);
  assert!(outcome.is_ok(), "the mailbox leaves the model: {:#}", outcome.unwrap_err());
  assert!(left_to_the_other.get() > 0, "no walk takes while only the other context has a message");
}

/// In the model both contexts share the queue of `usize::MAX`, as before #2456. The mailbox gives
/// the second context nothing at that action, and the message of the first one stays.
fn rejects_each_mutant(mode: ReplayMode) {
  let differs: fn(&Seen, &Seen) -> bool = |model, system| {
    let kept = Observed { of_first: model.state.of_first + 1, taken: Taken::Nothing, ..model.state };
    model.state.taken == Taken::OfFirst && system.state == kept
  };
  let mutant = "mutantSecondTakesOfFirst";
  assert_all_rejected([rejected_as_named(mutant, ContextsDriver::default(), Some(mutant), differs, |driver| {
    replay("mutantStepSecondTakesOfFirst", driver, mode)
  })]);
}

#[test]
fn calling_context_sentinel_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn calling_context_sentinel_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_context_sentinel_matches_quint_spec() {
  matches_the_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_context_sentinel_rejects_each_mutant() {
  rejects_each_mutant(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}
