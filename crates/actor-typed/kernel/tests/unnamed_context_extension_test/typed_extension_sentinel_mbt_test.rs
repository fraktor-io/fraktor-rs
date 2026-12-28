// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `crates/actor-typed/kernel/specs/boundary/typed_extension_sentinel_boundary.qnt` on the
//! extensions of a real typed system, whose callers run on a host that answers `Some(usize::MAX)`
//! to those without a name (#2456).
//!
//! | spec | the system |
//! |---|---|
//! | `namedCreates`, `unnamedCreates` | `register_extension` on a thread that the factory holds |
//! | `namedRegisters`, `unnamedRegisters` | `register_extension` on another thread |
//! | `namedLooksUp`, `unnamedLooksUp` | `extension` on another thread |
//! | `creationEnds` | the factory returns |
//!
//! A caller is at rest when it has its answer or has told that it waits. So a comparison never
//! depends on how fast a thread runs.

use std::{
  cell::{Cell, RefCell},
  convert::Infallible,
  env, io,
  rc::Rc,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, Receiver, RecvTimeoutError, Sender},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;
use fraktor_actor_port::execution_host;
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  behavior::Behaviors,
  extension::{Extension, ExtensionId},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as MbtResult, State, Step,
};
use serde::Deserialize;

use crate::host::{may_wait, Boundary, CONTEXT, CREATOR, FOLLOWER};

const SPEC: &str = "specs/boundary/typed_extension_sentinel_boundary.qnt";
const SEED: &str = "0x2456";
const SAMPLES: usize = 100;
const STEPS: usize = 5;

/// How long an answer that must come may take.
const LIMIT: Duration = Duration::from_secs(10);

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.trim().parse::<f64>().ok());
  duration.mul_f64(factor.unwrap_or(1.0))
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Call {
  NotAsked,
  Creating,
  Waiting,
  InProgress,
  Got,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  creator_named: bool,
  caller_named: bool,
  creator: Call,
  caller: Call,
  creations: usize,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
struct Seen {
  state: Observed,
}

/// The extension, which knows the number of its creation.
struct Counted(usize);

impl Extension for Counted {}

/// An extension whose factory waits until the replay lets it go.
#[derive(Clone)]
struct Held {
  creations: Arc<AtomicUsize>,
  entered: Sender<()>,
  go_on: Arc<Mutex<Receiver<()>>>,
}

impl ExtensionId for Held {
  type Ext = Counted;

  fn create_extension(&self, _system: &ActorSystem<Infallible>) -> Result<Counted, ExtensionError> {
    let number = self.creations.fetch_add(1, Ordering::SeqCst) + 1;
    self.entered.send(()).map_err(|_| ExtensionError::new("ReplayEnded", "nobody listens"))?;
    // A walk that ends early drops the sender, which lets the factory go.
    let _ = self.go_on.lock().unwrap().recv();
    Ok(Counted(number))
  }
}

#[derive(Clone, Copy)]
enum Access {
  Register,
  LookUp,
}

/// A system, the thread that creates the extension and the thread that asks for it.
struct Creation {
  system: Arc<ActorSystem<()>>,
  id: Held,
  entered: Receiver<()>,
  go_on: Sender<()>,
  creator_answer: Option<Receiver<Call>>,
  caller_answer: Option<Receiver<Call>>,
  seen: Observed,
}

impl Creation {
  fn new() -> Self {
    CONTEXT.set(CREATOR);
    let system = ActorSystem::new(Behaviors::empty::<()>(), "extension-sentinel", Arc::new(Boundary::default()));
    let (enter, entered) = mpsc::channel();
    let (go_on, held) = mpsc::channel();
    let id = Held { creations: Arc::default(), entered: enter, go_on: Arc::new(Mutex::new(held)) };
    let seen = Observed {
      creator_named: false,
      caller_named: false,
      creator: Call::NotAsked,
      caller: Call::NotAsked,
      creations: 0,
    };
    Self { system: Arc::new(system), id, entered, go_on, creator_answer: None, caller_answer: None, seen }
  }

  /// Asks for the extension on a thread that the host names `context`.
  fn ask(&self, context: usize, access: Access) -> (Receiver<Call>, Receiver<()>) {
    let (answer, answered) = mpsc::channel();
    let (wait, waits) = mpsc::channel();
    let (system, id) = (Arc::clone(&self.system), self.id.clone());
    thread::spawn(move || {
      CONTEXT.set(context);
      assert_eq!(execution_host().context_id(), Some(context), "the caller runs on the host of the model");
      may_wait(wait);
      let got = match access {
        | Access::Register => system.register_extension(&id),
        | Access::LookUp => system.extension(&id),
      };
      let call = match got {
        | Ok(extension) => {
          assert_eq!(extension.0, 1, "every caller gets the extension of the first creation");
          Call::Got
        },
        | Err(error) => {
          let error = error.to_string();
          assert!(error.contains("extension is being created"), "{error}");
          Call::InProgress
        },
      };
      // A replay that has ended listens no more.
      let _ = answer.send(call);
    });
    (answered, waits)
  }

  fn create(&mut self, named: bool) -> MbtResult {
    let (answer, _) = self.ask(if named { CREATOR } else { usize::MAX }, Access::Register);
    self.entered.recv_timeout(dilated(LIMIT))?;
    self.creator_answer = Some(answer);
    self.seen.creator_named = named;
    self.seen.creator = Call::Creating;
    Ok(())
  }

  fn call(&mut self, named: bool, access: Access) -> MbtResult {
    let (answer, waits) = self.ask(if named { FOLLOWER } else { usize::MAX }, access);
    self.seen.caller_named = named;
    let deadline = Instant::now() + dilated(LIMIT);
    loop {
      match answer.recv_timeout(dilated(Duration::from_millis(1))) {
        | Ok(call) => {
          self.seen.caller = call;
          return Ok(());
        },
        | Err(RecvTimeoutError::Disconnected) => return Err(io::Error::other("the caller panics").into()),
        | Err(RecvTimeoutError::Timeout) => {},
      }
      if waits.try_recv().is_ok() {
        self.seen.caller = Call::Waiting;
        self.caller_answer = Some(answer);
        return Ok(());
      }
      if Instant::now() >= deadline {
        return Err(io::Error::other("the caller neither waits nor gets an answer").into());
      }
    }
  }

  fn end(&mut self) -> MbtResult {
    self.go_on.send(())?;
    let creator = self.creator_answer.take().ok_or_else(|| io::Error::other("nobody creates"))?;
    self.seen.creator = creator.recv_timeout(dilated(LIMIT))?;
    if let Some(caller) = self.caller_answer.take() {
      self.seen.caller = caller.recv_timeout(dilated(LIMIT))?;
    }
    Ok(())
  }
}

/// How often the walks let a caller ask while the extension was created, by the way it asked. Only
/// one of the two had a name.
#[derive(Clone, Copy, Debug, Default)]
struct Walked {
  registered: usize,
  looked_up: usize,
}

/// What the driver tells the test.
#[derive(Default)]
struct Trail {
  walked: Cell<Walked>,
  /// The last action that was compared with the model, and what the system showed.
  last: RefCell<Option<(String, Seen)>>,
}

#[derive(Default)]
struct CreationDriver {
  creation: Option<Creation>,
  action: String,
  trail: Rc<Trail>,
}

impl CreationDriver {
  /// Lets a caller ask. In a mutant's walk the name differs from the one of the creator in kind.
  fn call(&mut self, named: Option<bool>, access: Access) -> MbtResult {
    let creation = self.creation.as_mut().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    let creator = creation.seen;
    let named = named.unwrap_or(!creator.creator_named);
    if creator.creator == Call::Creating && creator.creator_named != named {
      let mut walked = self.trail.walked.get();
      match access {
        | Access::Register => walked.registered += 1,
        | Access::LookUp => walked.looked_up += 1,
      }
      self.trail.walked.set(walked);
    }
    creation.call(named, access)
  }

  fn creation(&mut self) -> MbtResult<&mut Creation> {
    self.creation.as_mut().ok_or_else(|| io::Error::other("the walk begins with `init`").into())
  }
}

impl State<CreationDriver> for Seen {
  fn from_driver(driver: &CreationDriver) -> MbtResult<Self> {
    let creation = driver.creation.as_ref().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    let seen = Self { state: Observed { creations: creation.id.creations.load(Ordering::SeqCst), ..creation.seen } };
    *driver.trail.last.borrow_mut() = Some((driver.action.clone(), seen));
    Ok(seen)
  }
}

impl ReplayDriver for CreationDriver {
  type State = Seen;

  fn step(&mut self, step: &dyn StepView) -> MbtResult {
    self.action = step.action_taken().to_string();
    match step.action_taken() {
      | "init" => {
        self.creation = Some(Creation::new());
        Ok(())
      },
      | "namedCreates" => self.creation()?.create(true),
      | "unnamedCreates" => self.creation()?.create(false),
      | "namedRegisters" => self.call(Some(true), Access::Register),
      | "unnamedRegisters" => self.call(Some(false), Access::Register),
      | "namedLooksUp" => self.call(Some(true), Access::LookUp),
      | "unnamedLooksUp" => self.call(Some(false), Access::LookUp),
      | "mutantRegistrationWaits" => self.call(None, Access::Register),
      | "mutantLookupWaits" => self.call(None, Access::LookUp),
      | "creationEnds" => self.creation()?.end(),
      | "rest" => Ok(()),
      | other => Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
  }

  fn observe_state(&self) -> MbtResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for CreationDriver {
  type State = Seen;

  fn step(&mut self, step: &Step) -> MbtResult {
    ReplayDriver::step(self, step)
  }
}

/// Plays the walks of the model that take `step`.
fn replay(step: &str, driver: CreationDriver, mode: ReplayMode) -> MbtResult {
  let gen_config = RunConfig {
    spec: SPEC.to_string(),
    main: Some(String::from("typed_extension_sentinel_boundary")),
    init: Some(String::from("init")),
    step: Some(step.to_string()),
    max_samples: Some(SAMPLES),
    max_steps: Some(STEPS),
    seed: SEED.to_string(),
  };
  let config = Config { test_name: format!("typed_extension_sentinel {step}"), gen_config };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

fn matches_the_model(mode: ReplayMode) {
  let driver = CreationDriver::default();
  let trail = Rc::clone(&driver.trail);
  let outcome = replay("step", driver, mode);
  assert!(outcome.is_ok(), "the registry leaves the model: {:#}", outcome.unwrap_err());
  let walked = trail.walked.get();
  assert!(walked.registered > 0 && walked.looked_up > 0, "both changed answers are walked: {walked:?}");
}

/// In the model `usize::MAX` is a name that differs from the other one, as before #2456, and the
/// caller waits. The registry turns the caller away at that action.
fn rejects_each_mutant(mode: ReplayMode) {
  for (mutant, step) in
    [("mutantRegistrationWaits", "mutantStepRegistrationWaits"), ("mutantLookupWaits", "mutantStepLookupWaits")]
  {
    let driver = CreationDriver::default();
    let trail = Rc::clone(&driver.trail);
    let outcome = replay(step, driver, mode);
    let last = trail.last.take();
    let (action, seen) = last.unwrap_or_else(|| panic!("no walk of {step} is compared"));
    assert_eq!(action, mutant, "the first difference is at the action of the mutant: {seen:?}");
    let turned_away = Observed {
      creator_named: seen.state.creator_named,
      caller_named: !seen.state.creator_named,
      creator: Call::Creating,
      caller: Call::InProgress,
      creations: 1,
    };
    assert_eq!(seen.state, turned_away, "{mutant}: the registry turns the caller away");
    let stop = outcome.map_or_else(|error| format!("{error:#}").to_lowercase(), |()| String::new());
    assert!(stop.contains("state invariant failed"), "{mutant}: the replay stops at the comparison, not at {stop:?}");
  }
}

#[test]
fn typed_extension_sentinel_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn typed_extension_sentinel_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_extension_sentinel_matches_quint_spec() {
  matches_the_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_extension_sentinel_rejects_each_mutant() {
  rejects_each_mutant(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}
