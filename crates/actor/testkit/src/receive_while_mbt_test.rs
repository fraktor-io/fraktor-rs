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

//! Model-based tests that replay `specs/interface/receive_while_contract.qnt` traces against
//! [`TestProbe::receive_while`], [`TestProbe::fish_for_message`],
//! [`TestProbe::fish_for_specific_message`], and [`TestProbe::expect_no_message`]
//! via `quint-connect`.
//!
//! One trace is one call (`MODE_RECEIVE_WHILE`, `MODE_FISH`, or
//! `MODE_EXPECT_NO_MESSAGE`). Initial messages and arrivals reach the real
//! test actor immediately. The action that ends the call runs the blocking
//! Rust API and compares its result, last message and remaining queue.
//! `tick` and the individual picks inside the call advance the model only.
//!
//! Negative controls replay mutants for each mode:
//! - `receive_while` taking one message past its limit,
//! - `fish_for_message` leaving a non-matching message in the queue,
//! - `expect_no_message` failing without pulling the unexpected head.

use std::{
  io::Error as IoError,
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  sync::Arc,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{actor::actor_system::ActorSystem, message::Message};
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use crate::{
  test_kit::{ReceiveWhile, TestProbe},
  test_kit_extension::TestKitSettings,
  tests::{assert_rejected_as_named_with_start, assert_rejects_mutants_with_start, pick, run_mbt, MbtMutant, Mutant},
};

const SPEC: &str = "specs/interface/receive_while_contract.qnt";
const SEED: &str = "0x5ec";
const SAMPLES: usize = 90;
const STEPS: usize = 12;
const TICK: Duration = Duration::from_millis(10);
const MODE_RECEIVE_WHILE: i64 = 0;
const MODE_FISH: i64 = 1;
const MODE_EXPECT_NO_MESSAGE: i64 = 2;

#[derive(Debug, Eq, Deserialize)]
struct ReceiveWhileState {
  done: bool,
  failed: bool,
  picked: Vec<i64>,
  last: i64,
  queue: Vec<i64>,
}

impl PartialEq for ReceiveWhileState {
  fn eq(&self, other: &Self) -> bool {
    self.done == other.done
      && (!self.done
        || (self.failed == other.failed
          && self.picked == other.picked
          && self.last == other.last
          && self.queue == other.queue))
  }
}

fn even(message: &Message) -> Option<i64> {
  message.downcast_ref::<i64>().copied().filter(|value| value % 2 == 0)
}

fn is_even(message: &Message) -> bool {
  even(message).is_some()
}

fn catch_testkit_failure<T>(expected: &str, call: impl FnOnce() -> T) -> Option<T> {
  match catch_unwind(AssertUnwindSafe(call)) {
    | Ok(value) => Some(value),
    | Err(payload) => {
      let message =
        payload.downcast_ref::<String>().map(String::as_str).or_else(|| payload.downcast_ref::<&str>().copied());
      if message.is_some_and(|message| message.contains(expected)) {
        None
      } else {
        resume_unwind(payload);
      }
    },
  }
}

struct Ended {
  failed: bool,
  picked: Vec<i64>,
  last: i64,
}

struct Call {
  system: ActorSystem,
  probe: TestProbe,
  mode: i64,
  use_specific_fish: bool,
  limits: ReceiveWhile,
  /// What the call returned, whether it failed, and the last message right after it.
  ended: Option<Ended>,
  /// What the test actor holds after the call, in order.
  queue: Vec<i64>,
}

impl Call {
  fn new(step: &dyn StepView) -> Result<Self> {
    let mut system = ActorSystem::new("ReceiveWhileMbt", Arc::new(ChannelBoundary::new()));
    let mut probe = TestProbe::new(&mut system);
    let mode = pick(step, "callMode")?;
    let previous: i64 = pick(step, "previous")?;
    if previous >= 0 {
      let actor = probe.ref_handle();
      actor.tell(previous, actor.no_sender());
      let received = probe.expect_msg_type::<i64>();
      if received != previous {
        return Err(IoError::other(format!("the kit received {received}, not {previous}")).into());
      }
    }
    let limit: i64 = pick(step, "l")?;
    let idle_budget: i64 = pick(step, "idleB")?;
    let mut limits = ReceiveWhile::new().max(TICK * pick::<u32>(step, "maxB")?);
    if limit >= 0 {
      limits = limits.messages(usize::try_from(limit)?);
    }
    if idle_budget >= 0 {
      limits = limits.idle(TestKitSettings::from_system(&system).dilated(TICK * u32::try_from(idle_budget)?));
    }
    let mut call =
      Self { system, probe, mode, use_specific_fish: previous % 2 != 0, limits, ended: None, queue: Vec::new() };
    if mode == MODE_RECEIVE_WHILE || !pick::<bool>(step, "startEmpty")? {
      call.arrive(pick(step, "first")?);
      call.arrive(pick(step, "second")?);
    }
    Ok(call)
  }

  fn end(&mut self) {
    let (failed, picked) = match self.mode {
      | MODE_RECEIVE_WHILE => (false, self.probe.receive_while(self.limits, even)),
      | MODE_FISH => {
        let outcome = if self.use_specific_fish {
          catch_testkit_failure("during fishForSpecificMessage", || self.probe.fish_for_specific_message(TICK, even))
        } else {
          catch_testkit_failure("during fishForMessage", || {
            let matched = self.probe.fish_for_message(TICK, is_even);
            matched.downcast_ref::<i64>().copied().expect("matched message carries i64")
          })
        };
        (outcome.is_none(), outcome.into_iter().collect())
      },
      | MODE_EXPECT_NO_MESSAGE => {
        let wait = TestKitSettings::from_system(&self.system).dilated(TICK);
        let outcome = catch_testkit_failure("received unexpected message", || self.probe.expect_no_message(wait));
        (outcome.is_none(), Vec::new())
      },
      | other => panic!("unexpected mode {other}"),
    };
    let last = catch_testkit_failure("no message has been received yet", || {
      *self.probe.last_message().downcast_ref::<i64>().expect("last message carries i64")
    })
    .unwrap_or(-1);
    self.ended = Some(Ended { failed, picked, last });
    self.drain();
  }

  fn arrive(&mut self, message: i64) {
    let actor = self.probe.ref_handle();
    actor.tell(message, actor.no_sender());
    self.system.run_until_idle();
    if self.ended.is_some() {
      self.drain();
    }
  }

  fn drain(&mut self) {
    let held = self.probe.receive_while(ReceiveWhile::new().max(Duration::ZERO), |message| {
      Some(*message.downcast_ref::<i64>().expect("queued message carries i64"))
    });
    self.queue.extend(held);
  }
}

#[derive(Default)]
struct ReceiveWhileDriver {
  call: Option<Call>,
}

impl ReceiveWhileDriver {
  fn call(&mut self) -> Result<&mut Call> {
    self.call.as_mut().ok_or_else(|| IoError::other("no call before init").into())
  }
}

impl State<ReceiveWhileDriver> for ReceiveWhileState {
  fn from_driver(driver: &ReceiveWhileDriver) -> Result<Self> {
    let call = driver.call.as_ref().ok_or_else(|| IoError::other("no call before init"))?;
    let (failed, picked, last) = match &call.ended {
      | Some(ended) => (ended.failed, ended.picked.clone(), ended.last),
      | None => (false, Vec::new(), -1),
    };
    Ok(Self { done: call.ended.is_some(), failed, picked, last, queue: call.queue.clone() })
  }
}

impl ReplayDriver for ReceiveWhileDriver {
  type State = ReceiveWhileState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    // Only the initial state picks `l`. When a trace ends in a deadlock,
    // quint 0.32 names that state after the step action instead of `init`.
    if step.nondet_pick("l").is_some() {
      self.call = None;
      self.call = Some(Call::new(step)?);
      return Ok(());
    }
    match step.action_taken() {
      | "arrive" => {
        let message = pick(step, "m")?;
        self.call()?.arrive(message);
      },
      | "tick" | "takeAccepted" | "fishDiscard" => {},
      | "putBackRejected"
      | "fishMatch"
      | "expectNoMessageFail"
      | "limitReached"
      | "timeOutMax"
      | "timeOutIdle"
      | "fishTimeOut"
      | "expectNoMessagePass" => self.call()?.end(),
      | other => return Err(IoError::other(format!("unexpected receive_while action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ReceiveWhileDriver {
  type State = ReceiveWhileState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_while_matches_quint_spec() {
  run_mbt("receive_while_matches_quint_spec", SPEC, SEED, SAMPLES, STEPS, ReceiveWhileDriver::default())
    .expect("receive_while, fish_for_message, and expect_no_message follow the model");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_take_one_message_past_the_limit() {
  let mutant = Mutant::new(
    "past_limit",
    SPEC,
    "def underLimit: bool = limit < 0 or picked.length() < limit",
    "def underLimit: bool = limit < 0 or picked.length() <= limit",
  );
  // The real call stops at its limit: it ends there, picks no message past
  // it, and keeps the last message it saw (#979).
  assert_rejected_as_named_with_start(
    "receive_while_past_limit",
    ReceiveWhileDriver::default(),
    |model, rust| (model.done, &model.picked, model.last) != (rust.done, &rust.picked, rust.last),
    |step| step.nondet_pick("l").is_some(),
    Some(SAMPLES),
    |observed| run_mbt("receive_while_past_limit", mutant.spec(), SEED, SAMPLES, STEPS, observed),
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_fish_leaving_non_matching_message_in_queue() {
  assert_rejects_mutants_with_start::<ReceiveWhileDriver>(
    SPEC,
    (SEED, SAMPLES, STEPS),
    &[MbtMutant {
      name: "receive_while_fish_keeps_non_matching",
      from: "action fishMatch = fishMatchWithRetainedDiscards(false)",
      to: "action fishMatch = fishMatchWithRetainedDiscards(true)",
      at: "fishMatch",
      differs: |model, rust| model.queue.len() > rust.queue.len(),
    }],
    |step| step.nondet_pick("l").is_some(),
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_expect_no_message_leaving_unexpected_message_queued() {
  assert_rejects_mutants_with_start::<ReceiveWhileDriver>(
    SPEC,
    (SEED, SAMPLES, STEPS),
    &[MbtMutant {
      name: "receive_while_expect_no_message_keeps_head",
      from: "action expectNoMessageFail = expectNoMessageFailWithRetainedHead(false)",
      to: "action expectNoMessageFail = expectNoMessageFailWithRetainedHead(true)",
      at: "expectNoMessageFail",
      differs: |model, rust| model.queue.len() == rust.queue.len() + 1,
    }],
    |step| step.nondet_pick("l").is_some(),
  );
}
