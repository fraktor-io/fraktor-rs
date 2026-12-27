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

//! Replays the runs of `specs/watch_with_stash.qnt` against a real watcher:
//! a custom termination message registered with `watch_with` is stashed as the
//! custom message (not raw `Terminated`) and delivered in FIFO order after
//! `unstash_all` (#1837, GAP-DW-010).

use alloc::format;
use alloc::string::ToString;
use alloc::vec::Vec;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::error::IllegalStateException;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::PoisonPill;
use crate::kernel::actor::Props;
use crate::kernel::actor::Terminated;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{
  assert_all_rejected, assert_rejects_run_mutants, rejected_as_named, ChannelBoundary, RunMutant,
};

use crate::kernel::actor::supervision::ActorError;
use core::result;
const SPEC: &str = "../../crates/actor/kernel/specs/interface/watch_with_stash_contract.qnt";
const SEED: &str = "0x1837";
const RUNS: [&str; 5] = [
  "watchWithCustomMessageTest",
  "stashWatchWithAutoUnstashTest",
  "stashWatchWithThenUnstashAllTest",
  "stashUserAndWatchWithPreservesOrderTest",
  "stopWithoutWatchDeliversNothingTest",
];

enum Control {
  WatchWith,
  StartStashing,
  StartStashing1,
  UnstashAll,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CustomNotice;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct UserPayload;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Delivered {
  #[serde(rename = "CustomMsg")]
  Custom,
  #[serde(rename = "UserMsg")]
  User,
  #[serde(rename = "TerminatedMsg")]
  Terminated,
}

struct Seen {
  watching: bool,
  stashing: bool,
  stashed_count: usize,
  delivered: Vec<Delivered>,
}

struct WatchStashActor {
  target: ActorRef,
  stashing: bool,
  auto_unstash: bool,
  stashed_count: usize,
  seen: Arc<Mutex<Seen>>,
}

impl Actor for WatchStashActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(control) = message.downcast_ref::<Control>() {
      match control {
        | Control::WatchWith => {
          context.watch_with(&self.target, CustomNotice)?;
        },
        | Control::StartStashing => {
          self.stashing = true;
          self.auto_unstash = false;
        },
        | Control::StartStashing1 => {
          self.stashing = true;
          self.auto_unstash = true;
        },
        | Control::UnstashAll => {
          self.stashing = false;
          self.auto_unstash = false;
          self.stashed_count = 0;
          context.unstash_all();
        },
      }
    } else if self.stashing {
      context.stash();
      self.stashed_count += 1;
      if self.auto_unstash {
        self.stashing = false;
        self.auto_unstash = false;
        self.stashed_count = 0;
        context.unstash_all();
      }
    } else if message.is::<CustomNotice>() {
      self.seen.lock().delivered.push(Delivered::Custom);
    } else if message.is::<UserPayload>() {
      self.seen.lock().delivered.push(Delivered::User);
    } else if message.is::<Terminated>() {
      self.seen.lock().delivered.push(Delivered::Terminated);
    }
    let mut seen = self.seen.lock();
    seen.watching = context.is_watching(&self.target);
    seen.stashing = self.stashing;
    seen.stashed_count = self.stashed_count;
    Ok(())
  }
}

struct Fixture {
  system: ActorSystem,
  target: ActorRef,
  watcher: ActorRef,
  seen: Arc<Mutex<Seen>>,
}

impl Fixture {
  fn start() -> Self {
    let mut system = ActorSystem::new("WatchWithStashMBT", Arc::new(ChannelBoundary::new()));
    let target = system.actor_of(Props::empty());
    let seen = Arc::new(Mutex::new(Seen { watching: false, stashing: false, stashed_count: 0, delivered: Vec::new() }));
    let watcher = system.actor_of(Props::new({
      let target = target.clone();
      let seen = seen.clone();
      move || WatchStashActor {
        target: target.clone(),
        stashing: false,
        auto_unstash: false,
        stashed_count: 0,
        seen: seen.clone(),
      }
    }));
    system.run_until_idle();
    Self { system, target, watcher, seen }
  }

  fn step(&mut self, action: &str) -> Result {
    match action {
      | "WatchWith" => self.watcher.tell(Control::WatchWith, self.system.dead_letters()),
      | "StartStashing" => self.watcher.tell(Control::StartStashing, self.system.dead_letters()),
      | "StartStashing1" => self.watcher.tell(Control::StartStashing1, self.system.dead_letters()),
      | "SendUserMsg" => self.watcher.tell(UserPayload, self.system.dead_letters()),
      | "StopTarget" => self.target.tell(PoisonPill, self.system.dead_letters()),
      | "UnstashAll" => self.watcher.tell(Control::UnstashAll, self.system.dead_letters()),
      | other => return Err(IllegalStateException::new(format!("unexpected watch_with_stash action {other}")).into()),
    }
    self.system.run_until_idle();
    Ok(())
  }
}

impl Drop for Fixture {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct WatchStashState {
  watching: bool,
  target_alive: bool,
  stashing: bool,
  stashed_count: usize,
  delivered: Vec<Delivered>,
}

#[derive(Default)]
struct WatchWithStashDriver(Option<Fixture>);

impl ReplayDriver for WatchWithStashDriver {
  type State = WatchStashState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["s"], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "Init" {
      self.0 = None;
      self.0 = Some(Fixture::start());
      return Ok(());
    }
    let fixture = self.0.as_mut().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?;
    fixture.step(step.action_taken())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for WatchWithStashDriver {
  type State = WatchStashState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<WatchWithStashDriver> for WatchStashState {
  fn from_driver(driver: &WatchWithStashDriver) -> Result<Self> {
    let fixture = driver.0.as_ref().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?;
    let seen = fixture.seen.lock();
    Ok(Self {
      watching: seen.watching,
      target_alive: !fixture.system.is_actor_terminated(&fixture.target),
      stashing: seen.stashing,
      stashed_count: seen.stashed_count,
      delivered: seen.delivered.clone(),
    })
  }
}

fn run_config(run: &str) -> TestRunner<TestConfig> {
  TestRunner {
    test_name: run.to_string(),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: None,
      test: run.to_string(),
      max_samples: Some(1),
      seed: SEED.to_string(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn watch_with_termination_message_stashes_and_unstashes_mbt() {
  let mut failures = Vec::new();
  for run in RUNS {
    let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(run_config(run)), WatchWithStashDriver::default())
    } else {
      run_test(WatchWithStashDriver::default(), run_config(run))
    };
    if let Err(error) = replay_result {
      failures.push(format!("{run}: {error:#}"));
    }
  }
  assert!(failures.is_empty(), "the real watcher does not follow these runs:\n{}", failures.join("\n"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn watch_with_stash_rejects_raw_terminated_stash_mutants() {
  let differs: fn(&WatchStashState, &WatchStashState) -> bool =
    |model, rust| model.delivered == [Delivered::Terminated] && rust.delivered == [Delivered::Custom];
  let mutants: [RunMutant<'_, WatchStashState>; 1] = [RunMutant {
    name: "keeps-raw-terminated-on-stash",
    from: "action stopTarget: bool = stopTargetWith(true)",
    to: "action stopTarget: bool = stopTargetWith(false)",
    run: "stashWatchWithAutoUnstashTest",
    at: "StopTarget",
    differs,
  }];
  assert_rejects_run_mutants(SPEC, SEED, &mutants, WatchWithStashDriver::default);
  let auto_control = "bugStashesRawTerminatedOnAutoUnstashTest";
  let manual_control = "bugStashesRawTerminatedUntilUnstashAllTest";
  assert_all_rejected([
    rejected_as_named(auto_control, WatchWithStashDriver::default(), Some("StopTarget"), differs, |observed| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(run_config(auto_control)), observed)
      } else {
        run_test(observed, run_config(auto_control))
      }
    }),
    rejected_as_named(manual_control, WatchWithStashDriver::default(), Some("UnstashAll"), differs, |observed| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(run_config(manual_control)), observed)
      } else {
        run_test(observed, run_config(manual_control))
      }
    }),
  ]);
}
