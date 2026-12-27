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

//! Replays the runs of `specs/watch_with_registration.qnt` against a real
//! watcher: a second `watch` or `watch_with` for the same target keeps an
//! equal registration and fails the watcher on a different one, compared by
//! type and value (#1468).

use alloc::format;
use alloc::string::{String, ToString};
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
use crate::kernel::actor::logging::{Error, LogEvent};
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::PoisonPill;
use crate::kernel::actor::Props;
use crate::kernel::actor::Terminated;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{
  assert_all_rejected, assert_rejects_run_mutants, rejected_as_named, ChannelBoundary, RunMutant,
};

use crate::kernel::actor::supervision::ActorError;
use core::result;
const SPEC: &str = "../../crates/actor/kernel/specs/interface/watch_with_registration_contract.qnt";
const SEED: &str = "0x1468";
const RUNS: [&str; 6] = [
  "watchTwiceIsIdempotentTest",
  "watchWithAnEqualMessageIsIdempotentTest",
  "watchWithAnotherValueFailsTest",
  "watchAfterWatchWithFailsTest",
  "watchWithAfterWatchFailsTest",
  "redefinitionAfterUnwatchTest",
];
const NOT_OVERWRITTEN: &str = "termination message was not overwritten";
/// The two custom messages are two values of one type, so a comparison by
/// type alone takes them for the same message.
const FIRST: &str = "first";
const SECOND: &str = "second";

enum Command {
  Watch,
  WatchWith(String),
  Unwatch,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Received {
  NothingYet,
  GotTerminated,
  GotFirst,
  GotSecond,
}

/// What the watcher saw: whether it watched the target after its last
/// message, and the termination notice it received.
struct Seen {
  watching: bool,
  received: Received,
}

struct Watcher {
  target: ActorRef,
  seen: Arc<Mutex<Seen>>,
}

impl Actor for Watcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(command) = message.downcast_ref::<Command>() {
      match command {
        | Command::Watch => {
          context.watch(&self.target)?;
        },
        | Command::WatchWith(notice) => {
          context.watch_with(&self.target, notice.clone())?;
        },
        | Command::Unwatch => {
          context.unwatch(&self.target);
        },
      }
    } else {
      let received = if message.is::<Terminated>() {
        Received::GotTerminated
      } else {
        match message.downcast_ref::<String>().map(String::as_str) {
          | Some(FIRST) => Received::GotFirst,
          | Some(SECOND) => Received::GotSecond,
          | _ => Received::NothingYet,
        }
      };
      self.seen.lock().received = received;
    }
    self.seen.lock().watching = context.is_watching(&self.target);
    Ok(())
  }
}

struct Fixture {
  system: ActorSystem,
  target: ActorRef,
  watcher: ActorRef,
  seen: Arc<Mutex<Seen>>,
  failures: Arc<Mutex<usize>>,
}

impl Fixture {
  fn start() -> Result<Self> {
    let mut system = ActorSystem::new("WatchWithRegistrationMBT", Arc::new(ChannelBoundary::new()));
    let failures = Arc::new(Mutex::new(0));
    let counted = failures.clone();
    let listener = system.function_ref("not-overwritten", move |_: Option<&ActorRef>, message: Message| {
      if message
        .downcast_ref::<Error>()
        .is_some_and(|error| LogEvent::message(error).is_some_and(|text| text.contains(NOT_OVERWRITTEN)))
      {
        *counted.lock() += 1;
      }
    });
    if !system.event_stream().subscribe(Some(listener), EventClass::of::<Error>()) {
      return Err(IllegalStateException::new("the error listener was not subscribed".into()).into());
    }
    let target = system.actor_of(Props::empty());
    let seen = Arc::new(Mutex::new(Seen { watching: false, received: Received::NothingYet }));
    let watcher = system.actor_of(Props::new({
      let target = target.clone();
      let seen = seen.clone();
      move || Watcher { target: target.clone(), seen: seen.clone() }
    }));
    system.run_until_idle();
    Ok(Self { system, target, watcher, seen, failures })
  }

  fn step(&mut self, action: &str) -> Result {
    let command = match action {
      | "Watch" => Command::Watch,
      | "WatchWithFirst" => Command::WatchWith(String::from(FIRST)),
      | "WatchWithSecond" => Command::WatchWith(String::from(SECOND)),
      | "Unwatch" => Command::Unwatch,
      | "StopTarget" => {
        self.target.tell(PoisonPill, self.system.dead_letters());
        self.system.run_until_idle();
        return Ok(());
      },
      | other => return Err(IllegalStateException::new(format!("unexpected watch action {other}")).into()),
    };
    self.watcher.tell(command, self.system.dead_letters());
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
struct WatchState {
  target_alive: bool,
  watching: bool,
  failures: usize,
  received: Received,
}

#[derive(Default)]
struct WatchWithDriver(Option<Fixture>);

impl ReplayDriver for WatchWithDriver {
  type State = WatchState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["s"], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "Init" {
      self.0 = None;
      self.0 = Some(Fixture::start()?);
      return Ok(());
    }
    let fixture = self.0.as_mut().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?;
    fixture.step(step.action_taken())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for WatchWithDriver {
  type State = WatchState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<WatchWithDriver> for WatchState {
  fn from_driver(driver: &WatchWithDriver) -> Result<Self> {
    let fixture = driver.0.as_ref().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?;
    let seen = fixture.seen.lock();
    Ok(Self {
      target_alive: !fixture.system.is_actor_terminated(&fixture.target),
      watching: seen.watching,
      failures: *fixture.failures.lock(),
      received: seen.received,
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
fn a_second_watch_keeps_an_equal_registration_and_fails_on_another_mbt() {
  let mut failures = Vec::new();
  for run in RUNS {
    let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(run_config(run)), WatchWithDriver::default())
    } else {
      run_test(WatchWithDriver::default(), run_config(run))
    };
    if let Err(error) = replay_result {
      failures.push(format!("{run}: {error:#}"));
    }
  }
  assert!(failures.is_empty(), "the real watcher does not follow these runs:\n{}", failures.join("\n"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_second_watch_rejects_each_mutant_of_its_comparison() {
  let differs: fn(&WatchState, &WatchState) -> bool = |model, rust| model.failures != rust.failures;
  let compares_by_value = "= registered == requested";
  let mutants: [RunMutant<'_, WatchState>; 2] = [
    // #1468: the comparison before the fix, by the payload's type alone.
    RunMutant {
      name: "compares-by-type-only",
      from: compares_by_value,
      to: "= registered == requested or (registered != WatchingPlain and requested != WatchingPlain)",
      run: "watchWithAnotherValueFailsTest",
      at: "WatchWithSecond",
      differs,
    },
    // A second registration that overwrites the first instead of failing.
    RunMutant {
      name: "never-fails",
      from: compares_by_value,
      to: "= true",
      run: "watchAfterWatchWithFailsTest",
      at: "Watch",
      differs,
    },
  ];
  assert_rejects_run_mutants(SPEC, SEED, &mutants, WatchWithDriver::default);
  // #1798: the spec's own negative control, the #1468 comparison as a run
  // whose last state breaks the invariant.
  let control = "bugAcceptsAnotherValueTest";
  assert_all_rejected([rejected_as_named(
    control,
    WatchWithDriver::default(),
    Some("WatchWithSecond"),
    differs,
    |observed| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(run_config(control)), observed)
      } else {
        run_test(observed, run_config(control))
      }
    },
  )]);
}
