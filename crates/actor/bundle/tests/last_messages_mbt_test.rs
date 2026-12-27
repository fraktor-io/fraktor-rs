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

//! Replays `../kernel/specs/interface/last_messages_contract.qnt` on a real actor (#2688).
//!
//! The system is driven by hand until it has nothing left to do, and then the replay
//! compares. Whoever watches the actor, and whoever gets its reply, is outside that
//! system and hears everything on the thread that sends it. So the log has the order
//! in which the actor sends.
//!
//! The negative controls replay the broken runs of the model. Each expected difference
//! names the input that it follows and what the actor shows then.

use std::{
  cell::RefCell,
  collections::BTreeSet,
  rc::Rc,
  result,
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::LoggingSettings, ActorSystem},
    dead_letter::DeadLetter,
    logging::LogLevel,
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, FunctionRef, Kill, PoisonPill, Props, Terminated,
  },
  event::EventClass,
  message::Message,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

const SPEC: &str = "../kernel/specs/interface/last_messages_contract.qnt";
const SEED: &str = "0x271";

/// What everybody notes.
#[derive(Default)]
struct Facts {
  log: Vec<&'static str>,
  lost: usize,
  reply_sender: Option<ActorRef>,
}

type Notes = Arc<Mutex<Facts>>;

fn log(notes: &Notes, entry: &'static str) {
  notes.lock().expect("facts").log.push(entry);
}

/// What the reference is told.
struct Word;

/// What the actor does with a message.
enum Order {
  Remove,
  StopAndReply,
}

/// Tells its function reference something in its `postStop`.
struct Speaker {
  reference: Arc<Mutex<Option<FunctionRef>>>,
  notes: Notes,
}

impl Speaker {
  fn reference(&self) -> FunctionRef {
    self.reference.lock().expect("the reference").clone().expect("the actor has started")
  }
}

impl Actor for Speaker {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    let notes = Arc::clone(&self.notes);
    let reference = context.add_function_ref(move |_, _| log(&notes, "function"));
    *self.reference.lock().expect("the reference") = Some(reference);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    match message.downcast_ref::<Order>() {
      | Some(Order::Remove) => context.remove_function_ref(&self.reference())?,
      | Some(Order::StopAndReply) => context.stop_and_reply_after_termination(context.sender(), "done"),
      | None => {},
    }
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    log(&self.notes, "postStop");
    self.reference().tell(Word, context.self_ref());
    log(&self.notes, "returned");
    Ok(())
  }
}

/// What the replay compares, as `State` in the model.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  log: Vec<String>,
  lost: usize,
  reply_sender: String,
}

impl Observed {
  /// What `actor` shows in the fields in which it differs from this state of the model.
  fn shown_otherwise_by(&self, actor: &Self) -> String {
    let fields = |state: &Self| {
      let sender = &state.reply_sender;
      [format!("log={}", state.log.join(",")), format!("lost={}", state.lost), format!("replySender={sender}")]
    };
    let pairs = fields(self).into_iter().zip(fields(actor));
    let shown: Vec<_> = pairs.filter(|(model, actor)| model != actor).map(|(_, actor)| actor).collect();
    shown.join(" ")
  }
}

/// The actor of one walk.
struct Scene {
  system: ActorSystem,
  /// Has the watcher and the receiver of the reply.
  _outside: ActorSystem,
  actor: ActorRef,
  reference: FunctionRef,
  receiver: ActorRef,
  notes: Notes,
}

impl Scene {
  fn start() -> Self {
    let (notes, slot) = (Notes::default(), Arc::new(Mutex::new(None)));
    let silent = LoggingSettings::defaults().with_log_level(LogLevel::Off).with_stdout_log_level(LogLevel::Off);
    let setup = ActorSystemSetup::empty().with_setup(silent);
    let mut system = ActorSystem::with_setup("lastMessages", Arc::new(ChannelBoundary::new()), setup);
    let actor = system.actor_of({
      let (notes, slot) = (Arc::clone(&notes), Arc::clone(&slot));
      Props::new(move || Speaker { reference: Arc::clone(&slot), notes: Arc::clone(&notes) })
    });
    system.run_until_idle();
    let reference: FunctionRef = slot.lock().expect("the reference").clone().expect("the actor has started");

    let mut outside = ActorSystem::new("outside", Arc::new(ChannelBoundary::new()));
    let watcher = outside.function_ref("watcher", {
      let (notes, reference) = (Arc::clone(&notes), reference.as_actor_ref());
      move |_, message: Message| {
        if let Some(terminated) = message.downcast_ref::<Terminated>() {
          log(&notes, if terminated.target() == &reference { "referenceStopped" } else { "stopped" });
        } else if message.downcast_ref::<DeadLetter>().is_some_and(|letter| letter.message().is::<Word>()) {
          notes.lock().expect("facts").lost += 1;
        }
      }
    });
    system.watch(&watcher, &reference.as_actor_ref());
    system.watch(&watcher, &actor);
    system.event_stream().subscribe(Some(watcher), EventClass::of::<DeadLetter>());
    let receiver = outside.function_ref("receiver", {
      let notes = Arc::clone(&notes);
      move |sender: Option<&ActorRef>, _| {
        log(&notes, "reply");
        notes.lock().expect("facts").reply_sender = sender.cloned();
      }
    });
    system.run_until_idle();
    Self { system, _outside: outside, actor, reference, receiver, notes }
  }

  fn take(&mut self, step: &dyn StepView) -> Result {
    let nobody = self.system.dead_letters();
    match step.action_taken() {
      | "Start" => {},
      | "Tell" => self.reference.tell(Word, nobody),
      | "Remove" => self.actor.tell(Order::Remove, nobody),
      | "Stop" => match way_of(step)?.as_str() {
        | "stop" => self.system.stop(&self.actor),
        | "poisonPill" => self.actor.tell(PoisonPill, nobody),
        | "kill" => self.actor.tell(Kill, nobody),
        | "terminate" => drop(self.system.terminate()),
        | "reply" => self.actor.tell(Order::StopAndReply, self.receiver.clone()),
        | other => panic!("the model has another way to stop: {other}"),
      },
      | other => panic!("the model has another input: {other}"),
    }
    self.system.run_until_idle();
    Ok(())
  }

  fn observe(&self) -> Observed {
    let facts = self.notes.lock().expect("facts");
    let reply_sender = match &facts.reply_sender {
      | None => "",
      | Some(sender) if *sender == self.actor => "actor",
      | Some(sender) if *sender == self.receiver => "receiver",
      | Some(_) => "somebody else",
    };
    Observed {
      log: facts.log.iter().map(|entry| (*entry).to_owned()).collect(),
      lost: facts.lost,
      reply_sender: reply_sender.to_owned(),
    }
  }
}

fn way_of(step: &dyn StepView) -> Result<String> {
  let way = step.nondet_pick("way").expect("a stop has its way");
  Ok(String::deserialize(way.clone())?)
}

/// An input, and what the actor shows otherwise than the model after it.
type Difference = (String, String);

/// The inputs of the walks, and where a walk and the actor differ first.
/// `quint-connect` stops at the first error, so a difference is noted here and the
/// replay goes on with the next walk.
#[derive(Debug, Default)]
struct Trail {
  inputs: BTreeSet<String>,
  current: String,
  /// Whether the walk has a difference already.
  is_over: bool,
  differences: BTreeSet<Difference>,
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
    if let (Some(model), Some(actor), Some(trail)) = (&model.observed, &seen.observed, &seen.trail) {
      let shown = model.shown_otherwise_by(actor);
      if !shown.is_empty() {
        let mut trail = trail.borrow_mut();
        let difference = (trail.current.clone(), shown);
        trail.differences.insert(difference);
        trail.is_over = true;
      }
    }
    true
  }
}

#[derive(Default)]
struct Replay {
  scene: Option<Scene>,
  trail: Rc<RefCell<Trail>>,
}

impl ReplayDriver for Replay {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["now"], nondet: &["input"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let is_the_start = step.action_taken() == "Start";
    let mut trail = self.trail.borrow_mut();
    trail.is_over &= !is_the_start;
    if trail.is_over {
      return Ok(());
    }
    trail.current = step.action_taken().to_owned();
    if step.action_taken() == "Stop" {
      trail.current = format!("Stop by {}", way_of(step)?);
    }
    let input = trail.current.clone();
    trail.inputs.insert(input);
    if is_the_start {
      self.scene = Some(Scene::start());
    }
    self.scene.as_mut().expect("a walk begins with its start").take(step)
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
    let is_over = replay.trail.borrow().is_over;
    let observed = replay.scene.as_ref().filter(|_| !is_over).map(Scene::observe);
    Ok(Self { observed, trail: Some(Rc::clone(&replay.trail)) })
  }
}

/// Carries out a replay and returns what it has noted.
fn follow(run: impl FnOnce(Replay) -> Result) -> Trail {
  let replay = Replay::default();
  let trail = Rc::clone(&replay.trail);
  run(replay).unwrap_or_else(|error| panic!("the model was not replayed to its end: {error:#}"));
  Rc::into_inner(trail).expect("the replay has ended").into_inner()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_actor_follows_every_walk() {
  let gen_config = RunConfig {
    spec: SPEC.to_owned(),
    main: None,
    init: None,
    step: None,
    max_samples: Some(300),
    max_steps: Some(6),
    seed: SEED.to_owned(),
  };
  let config = Config { test_name: "last_messages".to_owned(), gen_config };
  let trail = follow(|replay| {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, replay)
    } else {
      run_test(replay, config)
    }
  });
  assert_eq!(trail.differences, BTreeSet::new());
  let ways = ["stop", "poisonPill", "kill", "terminate", "reply"].map(|way| format!("Stop by {way}"));
  let inputs: BTreeSet<_> = ["Start", "Tell", "Remove"].map(str::to_owned).into_iter().chain(ways).collect();
  assert_eq!(trail.inputs, inputs, "the walks have every input");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn each_broken_run_differs_at_its_last_input() {
  let gen_config = TestConfig {
    spec: SPEC.to_owned(),
    main: None,
    test: "bug.*Test".to_owned(),
    max_samples: Some(1),
    seed: SEED.to_owned(),
  };
  let config = Config { test_name: "last_messages bug.*Test".to_owned(), gen_config };
  let trail = follow(|replay| {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, replay)
    } else {
      run_test(replay, config)
    }
  });
  let whole = "log=postStop,function,returned,referenceStopped,stopped";
  let differences = [
    // The model ends the reference before `postStop`, and the last word is lost.
    ("Stop by stop", format!("{whole} lost=0")),
    // It skips `postStop` when the system ends.
    ("Stop by terminate", whole.to_owned()),
    // It sends the reply before the notices, or in the name of its receiver.
    ("Stop by reply", format!("{whole},reply")),
    ("Stop by reply", "replySender=actor".to_owned()),
    // It has the reference run its function after its end.
    ("Tell", "log=referenceStopped lost=1".to_owned()),
  ];
  let differences: BTreeSet<_> = differences.map(|(input, shown)| (input.to_owned(), shown)).into();
  assert_eq!(trail.differences, differences);
}
