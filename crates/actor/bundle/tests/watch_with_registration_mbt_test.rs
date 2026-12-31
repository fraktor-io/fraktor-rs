// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `../kernel/specs/interface/watch_with_registration_contract.qnt` on
//! a real watcher with public API alone: a second `watch` or `watchWith` for
//! the same target keeps an equal registration and fails the watcher on
//! another one. A message whose type has no `PartialEq` is equal only to itself
//! (#1468, #2604).

mod support {
  #[expect(dead_code, reason = "this replay asks which fields differ, not for their values")]
  mod replay_trail;
  pub(super) use replay_trail::{Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;
use std::result::Result as StdResult;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Error, LogEvent};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, PoisonPill, Props, Terminated};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result, State, Step};
use serde::Deserialize;

use support::{Compared, Differences, Fields, Trail};

const SPEC: &str = "../kernel/specs/interface/watch_with_registration_contract.qnt";
const SEED: &str = "0x2604";
const SAMPLES: usize = 400;
const STEPS: usize = 8;
const NOT_OVERWRITTEN: &str = "termination message was not overwritten";
/// Two values of one type, so a comparison by type alone takes them for the
/// same message.
const FIRST: &str = "first";
const SECOND: &str = "second";

/// A message whose type has no `PartialEq`, because `io::Error` has none. Both
/// objects of the model hold the same error, and differ in what tells the test
/// which one arrived.
struct Object {
  error: io::Error,
  is_other: bool,
}

impl Object {
  fn message(is_other: bool) -> Message {
    Message::new(Self { error: io::Error::other("gone"), is_other })
  }
}

/// A message of the model.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Notice {
  First,
  Second,
  Object,
  OtherObject,
}

enum Command {
  Watch,
  WatchWith(&'static str),
  WatchWithAny(Message),
  Unwatch,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Received {
  NothingYet,
  GotTerminated,
  Got(Notice),
}

/// What the watcher saw: whether it watched the target after its last message,
/// and the notice of the end of the target.
struct Seen {
  watching: bool,
  received: Received,
}

struct Watcher {
  target: ActorRef,
  seen: Arc<Mutex<Seen>>,
}

impl Actor for Watcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> StdResult<(), ActorError> {
    if let Some(command) = message.downcast_ref::<Command>() {
      match command {
        | Command::Watch => context.watch(&self.target)?,
        | Command::WatchWith(notice) => context.watch_with(&self.target, String::from(*notice))?,
        | Command::WatchWithAny(notice) => context.watch_with_any(&self.target, notice.clone())?,
        | Command::Unwatch => context.unwatch(&self.target),
      };
    } else {
      self.seen.lock().unwrap().received = received(&message);
    }
    self.seen.lock().unwrap().watching = context.is_watching(&self.target);
    Ok(())
  }
}

fn received(message: &Message) -> Received {
  if message.is::<Terminated>() {
    return Received::GotTerminated;
  }
  if let Some(object) = message.downcast_ref::<Object>() {
    assert_eq!(object.error.to_string(), "gone");
    return Received::Got(if object.is_other { Notice::OtherObject } else { Notice::Object });
  }
  match message.downcast_ref::<String>().map(String::as_str) {
    | Some(FIRST) => Received::Got(Notice::First),
    | Some(SECOND) => Received::Got(Notice::Second),
    | other => panic!("the watcher got a message that nobody registered: {other:?}"),
  }
}

struct Scene {
  system: ActorSystem,
  target: ActorRef,
  watcher: ActorRef,
  seen: Arc<Mutex<Seen>>,
  failures: Arc<Mutex<usize>>,
  /// The two objects without `PartialEq`. A request gives a handle of one.
  objects: [Message; 2],
}

impl Scene {
  fn start() -> Self {
    let mut system = ActorSystem::new("WatchWithRegistrationMbt", Arc::new(ChannelBoundary::new()));
    let failures = Arc::new(Mutex::new(0));
    let counted = Arc::clone(&failures);
    let listener = system.function_ref("not-overwritten", move |_: Option<&ActorRef>, message: Message| {
      let error = message.downcast_ref::<Error>();
      if error.and_then(LogEvent::message).is_some_and(|text| text.contains(NOT_OVERWRITTEN)) {
        *counted.lock().unwrap() += 1;
      }
    });
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Error>()));
    let target = system.actor_of(Props::empty());
    let seen = Arc::new(Mutex::new(Seen { watching: false, received: Received::NothingYet }));
    let watcher = system.actor_of(Props::new({
      let (target, seen) = (target.clone(), Arc::clone(&seen));
      move || Watcher { target: target.clone(), seen: Arc::clone(&seen) }
    }));
    system.run_until_idle();
    Self { system, target, watcher, seen, failures, objects: [false, true].map(Object::message) }
  }

  fn command(&self, command: Command) {
    self.watcher.tell(command, self.system.dead_letters());
  }

  fn watch_with(&self, notice: Notice) {
    self.command(match notice {
      | Notice::First => Command::WatchWith(FIRST),
      | Notice::Second => Command::WatchWith(SECOND),
      | Notice::Object => Command::WatchWithAny(self.objects[0].clone()),
      | Notice::OtherObject => Command::WatchWithAny(self.objects[1].clone()),
    });
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

/// What a user can see, as the model's `Observation` names it.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  target_alive: bool,
  watching: bool,
  failures: usize,
  received: Received,
}

impl Fields for Observation {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("targetAlive", self.target_alive.to_string()),
      ("watching", self.watching.to_string()),
      ("failures", self.failures.to_string()),
      ("received", format!("{:?}", self.received)),
    ]
  }
}

#[derive(Default)]
struct WatchDriver {
  scene: Option<Scene>,
  trail: Rc<RefCell<Trail>>,
  actions: Rc<RefCell<BTreeSet<String>>>,
}

impl WatchDriver {
  fn scene(&self) -> Result<&Scene> {
    Ok(self.scene.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?)
  }
}

impl ReplayDriver for WatchDriver {
  type State = Compared<Observation>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    self.actions.borrow_mut().insert(action.to_string());
    if action == "init" {
      self.scene = None;
      self.scene = Some(Scene::start());
      return Ok(());
    }
    let scene = self.scene()?;
    match action {
      | "watch" => scene.command(Command::Watch),
      | "unwatch" => scene.command(Command::Unwatch),
      | "stopTarget" => scene.target.tell(PoisonPill, scene.system.dead_letters()),
      | request if request == "watchWith" || request.starts_with("mutant") => {
        let message = step.nondet_pick("message").ok_or_else(|| io::Error::other("a request picks its message"))?;
        scene.watch_with(Notice::deserialize(message.clone())?);
      },
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    if let Some(scene) = &mut self.scene {
      scene.system.run_until_idle();
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    let scene = self.scene()?;
    let seen = scene.seen.lock().unwrap();
    let observation = Observation {
      target_alive: !scene.system.is_actor_terminated(&scene.target),
      watching: seen.watching,
      failures: *scene.failures.lock().unwrap(),
      received: seen.received,
    };
    Ok(Compared::observed(observation, &self.trail))
  }
}

impl Driver for WatchDriver {
  type State = Compared<Observation>;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state", "seen"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<WatchDriver> for Compared<Observation> {
  fn from_driver(driver: &WatchDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Plays walks of `step` on real watchers. Returns the actions they took and
/// where they left the model.
fn replay(step: &str) -> (BTreeSet<String>, Differences) {
  let driver = WatchDriver::default();
  let (trail, actions) = (Rc::clone(&driver.trail), Rc::clone(&driver.actions));
  let played = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(
      env!("CARGO_MANIFEST_DIR"),
      &Config {
        test_name: format!("watch_with_registration {step}"),
        gen_config: RunConfig {
          spec: SPEC.to_string(),
          main: None,
          init: None,
          step: Some(step.to_string()),
          max_samples: Some(SAMPLES),
          max_steps: Some(STEPS),
          seed: SEED.to_string(),
        },
      },
      driver,
    )
  } else {
    run_test(
      driver,
      Config {
        test_name: format!("watch_with_registration {step}"),
        gen_config: RunConfig {
          spec: SPEC.to_string(),
          main: None,
          init: None,
          step: Some(step.to_string()),
          max_samples: Some(SAMPLES),
          max_steps: Some(STEPS),
          seed: SEED.to_string(),
        },
      },
    )
  };
  played.unwrap_or_else(|error| panic!("`{step}` stopped the replay: {error:#}"));
  let (_, differences) = trail.borrow().outcome();
  (actions.take(), differences)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_second_watch_keeps_an_equal_registration_and_fails_on_another_mbt() {
  let (actions, differences) = replay("step");
  assert_eq!(differences, Differences::new(), "the watcher leaves the model");
  let every_action = ["init", "watch", "watchWith", "unwatch", "stopTarget"];
  assert_eq!(actions, every_action.map(String::from).into());
}

/// Each broken comparison parts from the watcher at its own request, and in the
/// number of failures alone.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_second_watch_rejects_each_mutant_of_its_comparison() {
  for (step, mutant) in [
    ("mutantStepNeverFails", "mutantNeverFails"),
    ("mutantStepComparesByTypeOnly", "mutantComparesByTypeOnly"),
    ("mutantStepTakesAnotherObjectForTheSame", "mutantTakesAnotherObjectForTheSame"),
    ("mutantStepRefusesTheSameObject", "mutantRefusesTheSameObject"),
  ] {
    let (_, differences) = replay(step);
    assert!(!differences.is_empty(), "no walk leaves `{mutant}`");
    for (action, fields) in &differences {
      let fields: Vec<_> = fields.iter().map(|(field, ..)| *field).collect();
      assert_eq!((action.as_str(), &fields[..]), (mutant, &["failures"][..]), "the failures it does not match differ");
    }
  }
}
