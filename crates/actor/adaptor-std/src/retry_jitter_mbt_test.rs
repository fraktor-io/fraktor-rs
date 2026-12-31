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

//! Model-based tests that replay `specs/impl/std_retry_jitter_seed_impl.qnt` against the
//! real mark, with negative controls (#2535).
//!
//! Each caller of the model is a thread. The function that it hands over stops
//! it before and after the seed is stored, so the walk decides who comes first.

use std::cell::RefCell;
use std::panic::{self, AssertUnwindSafe};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Arc;
use std::time::Duration;
use std::{env, io, result, thread};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use crate::retry_jitter::seed_unless_seeded;

const SPEC: &str = "specs/impl/std_retry_jitter_seed_impl.qnt";
const MAIN: &str = "std_retry_jitter_seed_replay";
const SEED: &str = "0x2535";
const SAMPLES: usize = 100;
const STEPS: usize = 12;
const CALLERS: usize = 3;

/// How long an answer that must come may take.
const PATIENCE: Duration = Duration::from_secs(10);

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.trim().parse::<f64>().ok());
  duration.mul_f64(factor.unwrap_or(1.0))
}

enum Cmd {
  GoOn,
  Fail,
}

/// A caller whose thread has not returned yet.
struct Caller {
  cmds: Sender<Cmd>,
  phases: Receiver<&'static str>,
}

/// Waits for the walk. A walk that has ended ends the thread too.
fn stop(cmds: &Receiver<Cmd>) {
  if !matches!(cmds.recv(), Ok(Cmd::GoOn)) {
    panic::resume_unwind(Box::new("the walk ends this call"));
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Observed {
  phase: Vec<String>,
  seeds: i64,
}

struct Replay {
  marked: Arc<AtomicBool>,
  seeds: Arc<AtomicI64>,
  callers: Vec<Option<Caller>>,
  phase: Vec<String>,
}

impl Replay {
  fn new() -> Self {
    Self {
      marked: Arc::default(),
      seeds: Arc::default(),
      callers: (0..CALLERS).map(|_| None).collect(),
      phase: vec!["out".to_owned(); CALLERS],
    }
  }

  fn call(&mut self, caller: usize) {
    let (cmds, told) = mpsc::channel();
    let (tell, phases) = mpsc::channel();
    let (marked, seeds) = (Arc::clone(&self.marked), Arc::clone(&self.seeds));
    thread::spawn(move || {
      let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
        seed_unless_seeded(&marked, |_seed| {
          match tell.send("seeding") {
            | Ok(()) | Err(_) => {},
          }
          stop(&told);
          seeds.fetch_add(1, Ordering::SeqCst);
          match tell.send("placed") {
            | Ok(()) | Err(_) => {},
          }
          stop(&told);
        });
      }));
      match tell.send(if outcome.is_ok() { "back" } else { "failed" }) {
        | Ok(()) | Err(_) => {},
      }
    });
    self.callers[caller] = Some(Caller { cmds, phases });
  }

  fn apply(&mut self, action: &str, caller: usize) -> Result {
    let gone = || io::Error::other(format!("caller {caller} does not run"));
    let cmd = match action {
      | "look" => None,
      | "place" | "finish" => Some(Cmd::GoOn),
      | "seedPanics" => Some(Cmd::Fail),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    };
    match cmd {
      | None => self.call(caller),
      | Some(cmd) => self.callers[caller].as_ref().ok_or_else(gone)?.cmds.send(cmd).map_err(|_| gone())?,
    }
    let phases = &self.callers[caller].as_ref().ok_or_else(gone)?.phases;
    phases.recv_timeout(dilated(PATIENCE))?.clone_into(&mut self.phase[caller]);
    Ok(())
  }

  fn observe(&self) -> Observed {
    Observed { phase: self.phase.clone(), seeds: self.seeds.load(Ordering::SeqCst) }
  }
}

/// The first state of a walk in which the model and the calls differ.
#[derive(Clone, Debug)]
struct Divergence {
  action: String,
  model: Observed,
  real: Observed,
}

#[derive(Debug, Default)]
struct Watch {
  walks: usize,
  seeded_at_once: usize,
  action: String,
  diverged: bool,
  found: Vec<Divergence>,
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
  /// Notes the first divergence of a walk and lets the replay go on with the
  /// next walk.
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

struct SeedDriver {
  replay: Replay,
  watch: Rc<RefCell<Watch>>,
}

impl State<SeedDriver> for Watched {
  fn from_driver(driver: &SeedDriver) -> Result<Self> {
    Ok(Self { state: driver.replay.observe(), watch: Some(Rc::clone(&driver.watch)) })
  }
}

impl ReplayDriver for SeedDriver {
  type State = Watched;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["s"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let mut watch = self.watch.borrow_mut();
    action.clone_into(&mut watch.action);
    if action.starts_with("start") {
      (watch.walks, watch.diverged) = (watch.walks + 1, false);
      self.replay = Replay::new();
      return Ok(());
    }
    if watch.diverged {
      return Ok(());
    }
    let caller = step.nondet_pick("c").ok_or_else(|| io::Error::other(format!("{action} names no caller")))?;
    self.replay.apply(action, usize::deserialize(caller.clone())?)?;
    watch.seeded_at_once += usize::from(action == "finish" && self.replay.observe().seeds > 1);
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SeedDriver {
  type State = Watched;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays every walk of the model from `init`.
fn replay(init: &str) -> Watch {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let watch = Rc::new(RefCell::new(Watch::default()));
  let driver = SeedDriver { replay: Replay::new(), watch: Rc::clone(&watch) };
  let config = Config {
    test_name: init.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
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
fn std_retry_jitter_seed_matches_quint_spec() {
  let watch = replay("start");
  assert!(watch.found.is_empty(), "the calls left the model: {:#?}", watch.found);
  assert!(watch.seeded_at_once > 0, "no walk has two calls that seed at once");
}

/// How a broken model first leaves the calls: what the model and the real call
/// say of the caller that looked.
const MUTANTS: &[(&str, &str, &str)] = &[
  // The model's caller finds the mark and returns, and the real one still seeds.
  ("startMarkFirst", "back", "seeding"),
  // The model's caller seeds again, and the real one finds the mark.
  ("startNeverMark", "seeding", "back"),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_retry_jitter_seed_rejects_each_mutant() {
  for (init, model, real) in MUTANTS {
    let found = replay(init).found;
    assert!(!found.is_empty(), "the calls matched every walk of {init}");
    let other = found.iter().find(|one| {
      let differing: Vec<_> =
        one.model.phase.iter().zip(&one.real.phase).filter(|(model, real)| model != real).collect();
      !(one.action == "look"
        && one.model.seeds == one.real.seeds
        && matches!(differing[..], [(in_model, in_real)] if in_model == model && in_real == real))
    });
    assert!(other.is_none(), "{init} left the calls in a way that is not listed: {other:#?}");
  }
}
