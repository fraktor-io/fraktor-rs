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
//! `crates/actor/kernel/specs/impl/receive_timeout_calling_thread_impl.qnt`
//! against a real [`ActorSystem`] with a calling-thread actor and a
//! self-driving scheduler (#2519).

use alloc::{borrow::ToOwned, format, string::String, sync::Arc as AllocArc, vec::Vec};
use core::result::Result as CoreResult;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use std::cell::RefCell;
use std::env;
use std::io;
use std::rc::Rc;
use std::sync::Arc as StdArc;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::receive_timeout_booking_mbt_test::{staged_calling_system, Stage, TICK};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::receive_timeout::{ReceiveTimeout, ReceiveTimeoutSetting};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::executor::executor_value::SharedTables;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::UncheckedSpec;

const SPEC: &str = "../../crates/actor/kernel/specs/impl/receive_timeout_calling_thread_impl.qnt";
const MAIN: &str = "receive_timeout_calling_thread_impl";
const SEED: &str = "0x2519";
const SAMPLES: usize = 40;
const STEPS: usize = 6;
const CALLING_ID: &str = "calling-thread-dispatcher";

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  drives_itself: bool,
  timeout_set: bool,
  look_booked: bool,
  fired: bool,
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
  fired_walks: usize,
  action: String,
  diverged: bool,
  found: Vec<Divergence>,
}

struct SetTimeoutMsg;

struct CallingActor {
  fired: AllocArc<AtomicBool>,
}

impl Actor for CallingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> CoreResult<(), ActorError> {
    if message.is::<SetTimeoutMsg>() {
      context.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::from_millis(2 * TICK)));
    } else if message.is::<ReceiveTimeout>() {
      context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
      self.fired.store(true, Ordering::Release);
    }
    Ok(())
  }
}

struct Replay {
  stage: StdArc<Stage>,
  system: ActorSystem,
  shared: Arc<SharedTables>,
  actor: ActorRef,
  fired: AllocArc<AtomicBool>,
  timeout_set: bool,
}

impl Replay {
  fn new() -> Self {
    let stage = StdArc::new(Stage::default());
    let mut system = staged_calling_system("CallingTimeoutMbt", &stage, CALLING_ID);
    let shared = system.executor_for_test().shared_arc();
    let fired = AllocArc::new(AtomicBool::new(false));
    let fired_clone = AllocArc::clone(&fired);
    let props = Props::new(move || CallingActor { fired: AllocArc::clone(&fired_clone) }).with_dispatcher(CALLING_ID);
    let actor = system.actor_of(props);
    system.run_until_idle();
    stage.wait_until("scheduler thread sleeps", |state| state.asleep);
    Self { stage, system, shared, actor, fired, timeout_set: false }
  }

  fn set_timeout(&mut self) {
    self.actor.tell(SetTimeoutMsg, self.system.dead_letters());
    self.stage.take_in();
    self.timeout_set = true;
  }

  fn tick(&mut self) {
    let booked = self.shared.inner.with(|state| state.receive_timeout_booking.covers(Duration::MAX));
    if booked {
      self.stage.with(|state| state.now += 4 * TICK);
      self.stage.take_in();
    }
  }

  fn observed(&self) -> Observed {
    let look_booked = self.shared.inner.with(|state| state.receive_timeout_booking.covers(Duration::MAX));
    Observed {
      drives_itself: self.shared.scheduler.drives_itself(),
      timeout_set: self.timeout_set,
      look_booked,
      fired: self.fired.load(Ordering::Acquire),
    }
  }
}

impl Drop for Replay {
  fn drop(&mut self) {
    self.stage.let_go();
    self.system.terminate();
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

struct CallingTimeoutDriver {
  replay: Option<Replay>,
  watch: Rc<RefCell<Watch>>,
}

impl State<CallingTimeoutDriver> for Watched {
  fn from_driver(driver: &CallingTimeoutDriver) -> Result<Self> {
    let state = driver.replay.as_ref().expect("replay initialized").observed();
    Ok(Self { state, watch: Some(Rc::clone(&driver.watch)) })
  }
}

impl ReplayDriver for CallingTimeoutDriver {
  type State = Watched;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["s"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let mut watch = self.watch.borrow_mut();
    action.clone_into(&mut watch.action);
    if action == "init" || action == "initSkipCallingThread" {
      (watch.walks, watch.diverged) = (watch.walks + 1, false);
      self.replay = Some(Replay::new());
      return Ok(());
    }
    if watch.diverged {
      return Ok(());
    }
    let replay = self.replay.as_mut().expect("replay initialized");
    match action {
      | "setTimeout" => {
        replay.set_timeout();
        Ok(())
      },
      | "tick" => {
        replay.tick();
        if replay.observed().fired {
          watch.fired_walks += 1;
        }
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

impl Driver for CallingTimeoutDriver {
  type State = Watched;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn replay(spec: &str, init: &str) -> Watch {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let watch = Rc::new(RefCell::new(Watch::default()));
  let driver = CallingTimeoutDriver { replay: None, watch: Rc::clone(&watch) };
  let config = Config {
    test_name: init.to_owned(),
    gen_config: RunConfig {
      spec: spec.to_owned(),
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

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_calling_thread_matches_quint_spec() {
  let watch = replay(SPEC, "init");
  assert!(watch.found.is_empty(), "real executor diverged from model: {:#?}", watch.found);
  assert!(watch.fired_walks > 0, "no walk fired a receive timeout");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_calling_thread_rejects_skip_calling_thread_mutant() {
  let watch = replay(UncheckedSpec::new(SPEC).path(), "initSkipCallingThread");
  assert!(!watch.found.is_empty(), "real executor must diverge from SkipCallingThread mutant");
  let first = &watch.found[0];
  assert_eq!(first.action, "setTimeout");
  assert!(!first.model.look_booked, "mutant leaves look unbooked: {first:#?}");
  assert!(first.real.look_booked, "real executor books look for calling-thread actor: {first:#?}");
}
