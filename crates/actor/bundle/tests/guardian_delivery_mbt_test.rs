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

//! Replays `../kernel/specs/interface/guardian_delivery_contract.qnt` on the real guardians.
//!
//! In Pekko v2.0.0:
//! - `Kill` fails a guardian and `PoisonPill` stops it (`ActorCell.scala:594-595`).
//! - The failure of `/` is logged once, as "guardian {} failed, shutting down!"
//!   (`ActorRefProvider.scala:485-488`). That of `/system` is logged as "guardian
//!   failed, shutting down system" (`:525-529`).
//! - What is left in a guardian that goes down reaches the dead letters with its own
//!   sender and recipient (`dispatch/Mailbox.scala:354-369`,
//!   `dispatch/Mailboxes.scala:70-71`).
//! - `ActorSystem.stop` stops `/user` itself, and then the system ends. It stops a
//!   top-level actor with a `StopChild` to `/user` (`ActorSystem.scala:970-978`,
//!   `ActorRefProvider.scala:326-329`, `:620-627`).
//!
//! The system is driven by hand: one piece of work for each input, and everything
//! that is left at `Drain`. The replay compares after every input.
//!
//! The negative control replays the runs of the model that have a broken step. Each
//! expected difference names the inputs up to it and the fields that it is in.

use core::any::Any;

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  rc::Rc,
  result,
  sync::{
    mpsc::{channel, Receiver},
    Arc, Mutex,
  },
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef,
    actor_system::{configuration::LoggingSettings, ActorSystem},
    dead_letter::DeadLetter,
    logging::{EventSink, LogEvent, LogLevel, LoggerSpec, LoggersSetup},
    setup::ActorSystemSetup,
    supervision::{ActorError, Directive, GuardianSupervisorStrategy, SupervisorStrategy},
    Actor, ActorContext, Kill, PoisonPill, Props,
  },
  event::EventClass,
  message::Message,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

const SPEC: &str = "../kernel/specs/interface/guardian_delivery_contract.qnt";
const SEED: &str = "0x417";
/// The model names it in the texts of its errors.
const SYSTEM_NAME: &str = "Stop";

/// The name of a cause, the source and the text of an `Error` event.
type ErrorEvent = (String, String, String);

#[derive(Default)]
struct Errors(Mutex<Vec<ErrorEvent>>);

impl EventSink for Errors {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      self.0.lock().expect("errors").push((
        event.cause_name().unwrap_or_default().to_owned(),
        event.log_source().to_owned(),
        event.message().expect("an error has a text").to_string(),
      ));
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// A top-level actor with a child of its own, so its stop takes more than one turn.
struct Member {
  has_child: bool,
}

impl Member {
  fn props(has_child: bool) -> Props {
    Props::new(move || Self { has_child })
  }
}

impl Actor for Member {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    if self.has_child {
      context.actor_of(Self::props(false), "b").expect("a free name");
    }
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"fail") {
      return Err(ActorError::message("expected"));
    }
    Ok(())
  }
}

/// What the replay compares, as `State` in the model.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  child_stopped: bool,
  system_terminated: bool,
  child_letters: Vec<String>,
  hook_senders: Vec<String>,
  errors: Vec<ErrorEvent>,
  root_kill_letters: Vec<(String, String)>,
}

impl Observed {
  fn differing_fields(&self, other: &Self) -> Vec<&'static str> {
    let fields = [
      ("childStopped", self.child_stopped == other.child_stopped),
      ("systemTerminated", self.system_terminated == other.system_terminated),
      ("childLetters", self.child_letters == other.child_letters),
      ("hookSenders", self.hook_senders == other.hook_senders),
      ("errors", self.errors == other.errors),
      ("rootKillLetters", self.root_kill_letters == other.root_kill_letters),
    ];
    fields.into_iter().filter_map(|(field, agrees)| (!agrees).then_some(field)).collect()
  }
}

/// The system of one run.
struct Scene {
  system: ActorSystem,
  root: ActorRef,
  child: ActorRef,
  errors: Arc<Errors>,
  hook_senders: Arc<Mutex<Vec<ActorRef>>>,
  letters: Receiver<DeadLetter>,
  /// Has the listener for the dead letters: a failed `/` stops the branch of `/system`.
  _outside: ActorSystem,
  seen: Observed,
}

impl Scene {
  fn start(hooked: bool) -> Self {
    let hook_senders = Arc::new(Mutex::new(Vec::new()));
    let silent = LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off);
    let loggers = LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]);
    let mut setup = ActorSystemSetup::empty().with_setup(silent).with_setup(loggers);
    if hooked {
      setup = setup.with_setup(Self::hooked_strategy(&hook_senders));
    }
    let mut system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup);
    let errors = Arc::new(Errors::default());
    system.set_event_sink(Arc::clone(&errors) as Arc<dyn EventSink>);
    let child = system.actor_of_named(Member::props(true), "a").expect("a free name");

    let (record, letters) = channel();
    let mut outside = ActorSystem::new("Outside", Arc::new(ChannelBoundary::new()));
    let listener = outside.function_ref("dead-letter-listener", move |_, message: Message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        record.send(letter.clone()).expect("the replay takes the letters");
      }
    });
    system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());
    if hooked {
      child.tell("fail", system.dead_letters());
    }
    system.run_until_idle();
    let root = system.resolve_actor_ref(&path(&[]));
    Self { system, root, child, errors, hook_senders, letters, _outside: outside, seen: Observed::default() }
  }

  fn hooked_strategy(senders: &Arc<Mutex<Vec<ActorRef>>>) -> GuardianSupervisorStrategy {
    let senders = Arc::clone(senders);
    GuardianSupervisorStrategy::new(move || {
      let senders = Arc::clone(&senders);
      SupervisorStrategy::default_strategy()
        .with_decider(|_, _| Directive::Resume)
        .with_child_terminated(move |context, _, _| senders.lock().expect("senders").push(context.sender()))
    })
  }

  /// Carries out one input.
  fn take(&mut self, input: &str) {
    let nobody = self.system.dead_letters();
    let user = self.system.guardian();
    match input {
      | "KillUserDirect" => user.tell(Kill, nobody),
      | "PoisonUserSelected" => self.system.actor_selection(&path(&["user"])).tell(PoisonPill, nobody),
      | "KillRootSelected" => self.system.actor_selection(&path(&[])).tell(Kill, nobody),
      // `/` has failed before these two, so both guardians are down and wait for
      // their children: the message stays in the mailbox and gets no turn.
      | "KillSystemSelected" => return self.system.actor_selection(&path(&["system"])).tell(Kill, nobody),
      | "KillRootDirect" => return self.root.tell(Kill, self.child.clone()),
      | "TellChild" => return self.child.tell("hello", nobody),
      | "StopUser" => return self.system.stop(&user),
      | "StopChild" => return self.system.stop(&self.child),
      | "RunChild" => {},
      | "Drain" => return self.system.run_until_idle(),
      | other => panic!("the model has another input: {other}"),
    }
    assert!(self.system.run_one(), "nothing runs for {input}");
  }

  fn observe(&mut self) -> Observed {
    for letter in self.letters.try_iter() {
      let recipient = letter.recipient();
      if letter.message().is::<Kill>() && *recipient == self.root {
        self.seen.root_kill_letters.push((self.name_of(letter.sender()), self.name_of(recipient)));
      } else if let Some(text) = letter.message().downcast_ref::<&'static str>().filter(|_| *recipient == self.child) {
        self.seen.child_letters.push((*text).to_owned());
      }
    }
    Observed {
      child_stopped: self.system.is_actor_terminated(&self.child),
      system_terminated: self.system.is_terminated(),
      hook_senders: self.hook_senders.lock().expect("senders").iter().map(|sender| self.name_of(sender)).collect(),
      errors: self.errors.0.lock().expect("errors").clone(),
      ..self.seen.clone()
    }
  }

  /// The name that the model has for `actor`.
  fn name_of(&self, actor: &ActorRef) -> String {
    if *actor == self.root {
      return "root".to_owned();
    }
    actor.path().name().to_owned()
  }
}

fn path(elements: &[&str]) -> ActorPath {
  let root = ActorPath::from_string(&format!("fraktor://{SYSTEM_NAME}")).expect("a root path");
  elements.iter().fold(root, |path, element| path.with_child(element))
}

/// The inputs of a run, and where the runs and the guardians differ first.
/// `quint-connect` stops at the first error, so a difference is noted here and the
/// replay goes on with the next run.
#[derive(Debug, Default)]
struct Trail {
  inputs: Vec<String>,
  /// The runs that the guardians have followed to their end.
  followed: BTreeSet<String>,
  /// The fields that differ after these inputs.
  differences: BTreeMap<String, Vec<&'static str>>,
}

impl Trail {
  fn is_over(&self) -> bool {
    self.differences.keys().any(|inputs| *inputs == self.inputs.join(" "))
  }
}

/// A state of the model, or what the replay sees with the trail to note it in.
#[derive(Debug)]
struct Compared {
  observed: Option<Observed>,
  trail: Option<Rc<RefCell<Trail>>>,
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Observed::deserialize(deserializer).map(|observed| Self { observed: Some(observed), trail: None })
  }
}

impl PartialEq for Compared {
  fn eq(&self, other: &Self) -> bool {
    let (model, seen) = if self.trail.is_some() { (other, self) } else { (self, other) };
    if let (Some(model), Some(guardians), Some(trail)) = (&model.observed, &seen.observed, &seen.trail) {
      let mut trail = trail.borrow_mut();
      let inputs = trail.inputs.join(" ");
      let fields = model.differing_fields(guardians);
      if !fields.is_empty() {
        trail.differences.insert(inputs, fields);
      } else if inputs.ends_with("Drain") {
        trail.followed.insert(inputs);
      }
    }
    true
  }
}

#[derive(Default)]
struct Replay {
  scene: Option<RefCell<Scene>>,
  trail: Rc<RefCell<Trail>>,
}

impl ReplayDriver for Replay {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["state"], nondet: &["state", "input"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "Ready" {
      let hooked = step.nondet_pick("hooked").expect("a run begins with its `/user`");
      self.scene = Some(RefCell::new(Scene::start(bool::deserialize(hooked.clone())?)));
      self.trail.borrow_mut().inputs.clear();
    } else if !self.trail.borrow().is_over() {
      self.trail.borrow_mut().inputs.push(step.action_taken().to_owned());
      self.scene.as_mut().expect("a run begins with its start").get_mut().take(step.action_taken());
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = Compared;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Compared {
  fn from_driver(replay: &Replay) -> Result<Self> {
    let is_over = replay.trail.borrow().is_over();
    let observed = replay.scene.as_ref().filter(|_| !is_over).map(|scene| scene.borrow_mut().observe());
    Ok(Self { observed, trail: Some(Rc::clone(&replay.trail)) })
  }
}

/// Follows the runs of the model with these names.
fn follow(runs: &str) -> Trail {
  let replay = Replay::default();
  let trail = Rc::clone(&replay.trail);
  let config = TestRunner {
    test_name: format!("guardian_delivery {runs}"),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: None,
      test: runs.to_owned(),
      max_samples: Some(1),
      seed: SEED.to_owned(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, replay)
    } else {
      run_test(replay, config)
    }
  }
  .unwrap_or_else(|error| panic!("{runs} was not replayed to its end: {error:#}"));
  Rc::into_inner(trail).expect("the replay has ended").into_inner()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_guardians_follow_every_run() {
  let trail = follow("(directUser|overlappingStop|downRoot|userStop|topLevelStop)Test");
  assert_eq!(trail.differences, BTreeMap::new());
  let runs = [
    "KillUserDirect Drain",
    "PoisonUserSelected KillRootSelected KillSystemSelected Drain",
    "KillRootSelected KillRootDirect Drain",
    "StopUser Drain",
    "TellChild StopChild RunChild Drain",
  ];
  assert_eq!(trail.followed, runs.map(str::to_owned).into());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn each_broken_run_differs_at_its_input() {
  let differences = [
    // The model has `/user` go on after a Kill or a stop.
    ("KillUserDirect Drain", vec!["childStopped", "systemTerminated"]),
    ("StopUser Drain", vec!["childStopped", "systemTerminated"]),
    // It has `/system` go on without `/`, and loses the second Kill of `/`.
    ("PoisonUserSelected KillRootSelected KillSystemSelected Drain", vec!["errors"]),
    ("KillRootSelected KillRootDirect Drain", vec!["rootKillLetters"]),
    // It stops the child without `/user`.
    ("TellChild StopChild RunChild", vec!["childStopped", "childLetters"]),
  ];
  let trail = follow("bug.*Test");
  assert_eq!(trail.differences, differences.map(|(inputs, fields)| (inputs.to_owned(), fields)).into());
}
