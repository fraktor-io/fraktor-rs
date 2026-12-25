// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Model-based tests that replay
//! `specs/boundary/std_shutdown_hook_thread_boundary.qnt` against the real
//! [`ShutdownHookRegistry`], with a negative control (#2714).

use alloc::boxed::Box;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, ThreadId};
use std::{env, io, result};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use crate::shutdown_hooks::shutdown_hook_registry::ShutdownHookRegistry;

const SPEC: &str = "specs/boundary/std_shutdown_hook_thread_boundary.qnt";
const MAIN: &str = "std_shutdown_hook_thread_boundary";
const SEED: &str = "0x2714";
const SAMPLES: usize = 60;
const STEPS: usize = 6;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  registered: i64,
  triggered: bool,
  ran_on_own_thread: i64,
  ran_on_caller: i64,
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
  triggered_walks: usize,
  action: String,
  diverged: bool,
  found: Vec<Divergence>,
}

struct Replay {
  registry: ShutdownHookRegistry,
  registered: i64,
  triggered: bool,
  caller_id: Arc<Mutex<Option<ThreadId>>>,
  ran_on_own_thread: Arc<AtomicI64>,
  ran_on_caller: Arc<AtomicI64>,
}

impl Replay {
  fn new() -> Self {
    Self {
      registry: ShutdownHookRegistry::new(),
      registered: 0,
      triggered: false,
      caller_id: Arc::new(Mutex::new(None)),
      ran_on_own_thread: Arc::new(AtomicI64::new(0)),
      ran_on_caller: Arc::new(AtomicI64::new(0)),
    }
  }

  fn add_hook(&mut self) {
    let caller_id = Arc::clone(&self.caller_id);
    let own = Arc::clone(&self.ran_on_own_thread);
    let caller = Arc::clone(&self.ran_on_caller);
    let index = self.registered + 1;
    self
      .registry
      .add_hook(
        &format!("mbt-thread-hook-{index}"),
        Box::new(move || {
          let tid = thread::current().id();
          if *caller_id.lock().unwrap() == Some(tid) {
            caller.fetch_add(1, Ordering::AcqRel);
          } else {
            own.fetch_add(1, Ordering::AcqRel);
          }
        }),
      )
      .expect("add_hook before trigger succeeds");
    self.registered += 1;
  }

  fn run_hooks(&mut self) {
    *self.caller_id.lock().unwrap() = Some(thread::current().id());
    assert!(self.registry.run_hooks(), "first run_hooks initiates shutdown");
    self.triggered = true;
  }

  fn observed(&self) -> Observed {
    Observed {
      registered: self.registered,
      triggered: self.triggered,
      ran_on_own_thread: self.ran_on_own_thread.load(Ordering::Acquire),
      ran_on_caller: self.ran_on_caller.load(Ordering::Acquire),
    }
  }
}

#[derive(Debug)]
struct Watched {
  state: Observed,
  watch: Option<Rc<RefCell<Watch>>>,
}

impl<'de> Deserialize<'de> for Watched {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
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

struct HookThreadDriver {
  replay: Replay,
  watch: Rc<RefCell<Watch>>,
}

impl State<HookThreadDriver> for Watched {
  fn from_driver(driver: &HookThreadDriver) -> Result<Self> {
    Ok(Self { state: driver.replay.observed(), watch: Some(Rc::clone(&driver.watch)) })
  }
}

impl ReplayDriver for HookThreadDriver {
  type State = Watched;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["s"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let mut watch = self.watch.borrow_mut();
    action.clone_into(&mut watch.action);
    if action == "init" || action == "initFirstHookOnCaller" {
      (watch.walks, watch.diverged) = (watch.walks + 1, false);
      self.replay = Replay::new();
      return Ok(());
    }
    if watch.diverged {
      return Ok(());
    }
    match action {
      | "addHook" => {
        self.replay.add_hook();
        Ok(())
      },
      | "runHooks" => {
        self.replay.run_hooks();
        watch.triggered_walks += 1;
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

impl Driver for HookThreadDriver {
  type State = Watched;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn replay(init: &str) -> Watch {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let watch = Rc::new(RefCell::new(Watch::default()));
  let driver = HookThreadDriver { replay: Replay::new(), watch: Rc::clone(&watch) };
  let config = Config {
    test_name: init.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: Some(MAIN.to_owned()),
      init: Some(init.to_owned()),
      step: Some("step".to_owned()),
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
fn std_shutdown_hook_thread_matches_quint_spec() {
  let watch = replay("init");
  assert!(watch.found.is_empty(), "real registry diverged from model: {:#?}", watch.found);
  assert!(watch.triggered_walks > 0, "no walk triggered runHooks");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_shutdown_hook_thread_rejects_first_hook_on_caller_mutant() {
  let watch = replay("initFirstHookOnCaller");
  assert!(!watch.found.is_empty(), "real registry must diverge from FirstHookOnCaller mutant");
  let first = &watch.found[0];
  assert_eq!(first.action, "runHooks");
  assert_eq!(first.model.ran_on_caller, 1, "mutant expects first hook on caller: {first:#?}");
  assert_eq!(first.real.ran_on_caller, 0, "real registry runs no hook on caller: {first:#?}");
  assert_eq!(first.real.ran_on_own_thread, first.real.registered, "real registry runs all hooks on own threads");
}
