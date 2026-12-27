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

//! Replays `message_sender_contract.qnt`: whom a message names as its sender,
//! also when it was sent without one (#101).
//!
//! The caller drives this system. The mailbox of the subject runs in one go,
//! so a message that waits is sent once the next step says what becomes of it.

use std::{
  cell::RefCell,
  collections::BTreeSet,
  io, mem,
  rc::Rc,
  result,
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, dead_letter::DeadLetter, supervision::ActorError, Actor,
    ActorContext, ActorIdentity, Identify, Props, UnhandledMessage,
  },
  event::EventClass,
  message::Message,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

const SPEC: &str = "../kernel/specs/interface/message_sender_contract.qnt";
const SEED: &str = "0x101";

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Origin {
  Nobody,
  Asker,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Named {
  Missing,
  DeadLetters,
  TheAsker,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Reader {
  Unread,
  TheActor,
  TheAnswer,
  TheNextActor,
  TheFunction,
  TheUnhandledMessage,
  TheDeadLetter,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Reading {
  reader: Reader,
  who: Named,
}

const QUIET: Reading = Reading { reader: Reader::Unread, who: Named::Missing };

/// The senders that were read since the last step, by the names of the model.
#[derive(Clone)]
struct Readings {
  asker: ActorRef,
  dead_letters: ActorRef,
  taken: Arc<Mutex<Vec<Reading>>>,
}

impl Readings {
  fn name(&self, sender: &ActorRef) -> Named {
    if sender.is_no_sender() {
      Named::Missing
    } else if *sender == self.asker {
      Named::TheAsker
    } else if *sender == self.dead_letters {
      Named::DeadLetters
    } else {
      panic!("{sender} is no sender of the model")
    }
  }

  fn note(&self, reader: Reader, sender: &ActorRef) {
    self.taken.lock().unwrap().push(Reading { reader, who: self.name(sender) });
  }

  fn take(&self) -> Reading {
    match mem::take(&mut *self.taken.lock().unwrap()).as_slice() {
      | [] => QUIET,
      | [reading] => *reading,
      | several => panic!("one step showed {several:?}"),
    }
  }
}

struct Job;

struct Answer;

/// Tells the subject what to do before it goes on with its messages.
#[derive(Clone, Copy)]
struct Control {
  unstashes: bool,
  stops: bool,
}

#[derive(Clone, Copy)]
enum Order {
  ReadSender,
  Answer,
  Forward,
  ForwardToFunction,
  LeaveUnhandled,
  Stash,
}

/// The actor whose messages the model follows.
struct Subject {
  order: Arc<Mutex<Order>>,
  next: ActorRef,
  function: ActorRef,
  readings: Readings,
}

impl Actor for Subject {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(control) = message.downcast_ref::<Control>() {
      if control.unstashes {
        context.unstash_all();
      }
      if control.stops {
        context.stop(&context.self_ref());
      }
      return Ok(());
    }
    let order = *self.order.lock().unwrap();
    match order {
      | Order::ReadSender => self.readings.note(Reader::TheActor, &context.sender()),
      | Order::Answer => context.tell(&context.sender(), Answer),
      | Order::Forward => self.next.forward(message, context),
      | Order::ForwardToFunction => self.function.forward(message, context),
      | Order::LeaveUnhandled => context.unhandled(Job),
      | Order::Stash => context.stash()?,
    }
    Ok(())
  }
}

/// Reads the sender of what is forwarded to it.
struct Next(Readings);

impl Actor for Next {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    self.0.note(Reader::TheNextActor, &context.sender());
    Ok(())
  }
}

/// Notes the answers that arrive at the sender itself.
struct Asker(Arc<Mutex<Vec<Reading>>>);

impl Actor for Asker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    assert!(is_answer(&message), "only answers are sent to the asker");
    self.0.lock().unwrap().push(Reading { reader: Reader::TheAnswer, who: Named::TheAsker });
    Ok(())
  }
}

fn is_answer(message: &Message) -> bool {
  message.is::<Answer>() || message.is::<ActorIdentity>()
}

/// Notes what the system publishes about messages that no actor handled.
struct Listener(Readings);

impl Actor for Listener {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(unhandled) = message.downcast_ref::<UnhandledMessage>() {
      self.0.note(Reader::TheUnhandledMessage, unhandled.sender());
    } else if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      if is_answer(letter.message()) {
        self.0.note(Reader::TheAnswer, letter.recipient());
      } else {
        self.0.note(Reader::TheDeadLetter, letter.sender());
      }
    }
    Ok(())
  }
}

/// The message that waits for the subject.
#[derive(Clone, Copy)]
enum Waiting {
  Nothing,
  Sent(Origin),
  Unstashed,
}

struct Scene {
  system: ActorSystem,
  subject: ActorRef,
  function: ActorRef,
  order: Arc<Mutex<Order>>,
  waiting: Waiting,
  readings: Readings,
}

impl Scene {
  fn new() -> Self {
    let mut system = ActorSystem::new("MessageSender", Arc::new(ChannelBoundary::new()));
    let taken = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&taken);
    let asker = system.actor_of(Props::new(move || Asker(Arc::clone(&seen))));
    let readings = Readings { asker, dead_letters: system.dead_letters(), taken };
    let watched = readings.clone();
    let listener = system.actor_of(Props::new(move || Listener(watched.clone())));
    for class in [EventClass::of::<DeadLetter>(), EventClass::of::<UnhandledMessage>()] {
      assert!(system.event_stream().subscribe(Some(listener.clone()), class));
    }
    let watched = readings.clone();
    let next = system.actor_of(Props::new(move || Next(watched.clone())));
    let watched = readings.clone();
    let function = system.function_ref("reader", move |sender, _message| match sender {
      | Some(sender) => watched.note(Reader::TheFunction, sender),
      | None => watched.taken.lock().unwrap().push(Reading { reader: Reader::TheFunction, who: Named::Missing }),
    });
    let order = Arc::new(Mutex::new(Order::ReadSender));
    let (given, watched, target) = (Arc::clone(&order), readings.clone(), function.clone());
    let subject = system.actor_of(Props::new(move || Subject {
      order: Arc::clone(&given),
      next: next.clone(),
      function: target.clone(),
      readings: watched.clone(),
    }));
    system.run_until_idle();
    Self { system, subject, function, order, waiting: Waiting::Nothing, readings }
  }

  fn sender(&self, origin: Origin, target: &ActorRef) -> ActorRef {
    match origin {
      | Origin::Nobody => target.no_sender(),
      | Origin::Asker => self.readings.asker.clone(),
    }
  }

  fn send(&self, origin: Origin) {
    self.subject.tell(Job, self.sender(origin, &self.subject));
  }

  fn control(&self, control: Control) {
    self.subject.tell(control, self.subject.no_sender());
  }

  fn tell(&mut self, origin: Origin) {
    if self.subject.is_terminated() {
      self.send(origin);
      self.system.run_until_idle();
    } else {
      self.waiting = Waiting::Sent(origin);
    }
  }

  /// Has the subject do `order` with the message that waits.
  fn handle(&mut self, order: Order) {
    *self.order.lock().unwrap() = order;
    match mem::replace(&mut self.waiting, Waiting::Nothing) {
      | Waiting::Sent(origin) => self.send(origin),
      | Waiting::Unstashed => self.control(Control { unstashes: true, stops: false }),
      | Waiting::Nothing => panic!("no message waits"),
    }
    self.system.run_until_idle();
  }

  /// Stops the subject with the message that waits still in its mailbox.
  fn stop(&mut self) {
    let waiting = mem::replace(&mut self.waiting, Waiting::Nothing);
    self.control(Control { unstashes: matches!(waiting, Waiting::Unstashed), stops: true });
    if let Waiting::Sent(origin) = waiting {
      self.send(origin);
    }
    self.system.run_until_idle();
  }

  fn identify(&mut self, origin: Origin) {
    self.subject.tell(Identify::new(7), self.sender(origin, &self.subject));
    self.system.run_until_idle();
  }

  fn tell_function(&self, origin: Origin) {
    self.function.tell(Job, self.sender(origin, &self.function));
  }
}

/// Where a walk first differs: the action, the field, and what the model and
/// the kernel have there.
type Difference = (String, &'static str, String, String);

#[derive(Debug, Default)]
struct Log {
  actions: BTreeSet<String>,
  action: String,
  /// Whether the walk under way has differed.
  differs: bool,
  /// The first difference of each walk that has one.
  differences: Vec<Difference>,
}

#[derive(Debug, Deserialize)]
struct Observed {
  alive: bool,
  shown: Reading,
  /// Set in what the kernel shows, not in a state of the model.
  #[serde(skip)]
  log: Option<Rc<RefCell<Log>>>,
}

impl PartialEq for Observed {
  /// Notes the first difference of a walk and lets the replay go on, so that
  /// the test can name it.
  fn eq(&self, other: &Self) -> bool {
    let (model, kernel) = if self.log.is_none() { (self, other) } else { (other, self) };
    let mut log = kernel.log.as_ref().expect("the kernel's side has the log").borrow_mut();
    if log.differs {
      return true;
    }
    let text = |reading: Reading| format!("{:?} {:?}", reading.reader, reading.who);
    let difference = if model.alive != kernel.alive {
      ("alive", model.alive.to_string(), kernel.alive.to_string())
    } else if model.shown != kernel.shown {
      ("shown", text(model.shown), text(kernel.shown))
    } else {
      return true;
    };
    let (field, expected, actual) = difference;
    let action = log.action.clone();
    log.differs = true;
    log.differences.push((action, field, expected, actual));
    true
  }
}

#[derive(Default)]
struct SenderDriver {
  scene: Option<Scene>,
  shown: Option<Reading>,
  log: Rc<RefCell<Log>>,
}

impl SenderDriver {
  fn scene(&mut self) -> &mut Scene {
    self.scene.as_mut().expect("a walk begins with a scene")
  }

  fn begin(&mut self) -> &mut Scene {
    self.scene.insert(Scene::new())
  }
}

fn origin(step: &dyn StepView) -> Result<Origin> {
  let value = step.nondet_pick("origin").ok_or_else(|| io::Error::other("missing nondet pick `origin`"))?;
  Ok(Origin::deserialize(value.clone())?)
}

impl ReplayDriver for SenderDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    {
      let mut log = self.log.borrow_mut();
      log.actions.insert(action.into());
      log.action = action.into();
      log.differs &= !action.starts_with("init");
    }
    match action {
      | "init" => {
        self.begin();
      },
      | "initNobodyQueued" => self.begin().tell(Origin::Nobody),
      | "initAskerStashed" => {
        let scene = self.begin();
        scene.tell(Origin::Asker);
        scene.handle(Order::Stash);
      },
      | "initStopped" => self.begin().stop(),
      | "tell" => {
        let origin = origin(step)?;
        self.scene().tell(origin);
      },
      | "mutantDeadLetterNamesNobody" => self.scene().tell(Origin::Nobody),
      | "readSender" | "mutantActorReadsNobody" => self.scene().handle(Order::ReadSender),
      | "answer" | "mutantAnswerIsLost" => self.scene().handle(Order::Answer),
      | "identify" => {
        let origin = origin(step)?;
        self.scene().identify(origin);
      },
      | "forward" => self.scene().handle(Order::Forward),
      | "forwardToFunction" | "mutantForwardPassesNobody" => self.scene().handle(Order::ForwardToFunction),
      | "leaveUnhandled" | "mutantUnhandledNamesNobody" => self.scene().handle(Order::LeaveUnhandled),
      | "tellFunction" => {
        let origin = origin(step)?;
        self.scene().tell_function(origin);
      },
      | "mutantFunctionGetsDeadLetters" => self.scene().tell_function(Origin::Nobody),
      | "stash" => self.scene().handle(Order::Stash),
      | "unstash" | "mutantUnstashForgetsTheSender" => self.scene().waiting = Waiting::Unstashed,
      | "stop" => self.scene().stop(),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    self.shown = Some(self.scene().readings.take());
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SenderDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<SenderDriver> for Observed {
  fn from_driver(driver: &SenderDriver) -> Result<Self> {
    let scene = driver.scene.as_ref().expect("a walk begins with a scene");
    Ok(Self {
      alive: !scene.subject.is_terminated(),
      shown: driver.shown.expect("a step was taken"),
      log: Some(Rc::clone(&driver.log)),
    })
  }
}

/// Plays walks of `main` from `init` by `step` on the kernel.
fn replay(main: &str, init: &str, step: &str, samples: usize, steps: usize) -> Log {
  let driver = SenderDriver::default();
  let log = Rc::clone(&driver.log);
  let config = Config {
    test_name: format!("message_sender {step}"),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: Some(main.into()),
      init: Some(init.into()),
      step: Some(step.into()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.into(),
    },
  };
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  Rc::into_inner(log).expect("the replay has ended").into_inner()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn message_sender_matches_quint_spec() {
  let log = replay("message_sender", "init", "step", 200, 12);
  assert_eq!(log.differences, Vec::<Difference>::new());
  let actions = [
    "init",
    "tell",
    "readSender",
    "answer",
    "identify",
    "forward",
    "forwardToFunction",
    "leaveUnhandled",
    "tellFunction",
    "stash",
    "unstash",
    "stop",
  ];
  assert_eq!(log.actions, actions.map(String::from).into(), "the walks take every action");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn message_sender_rejects_each_mutant() {
  for (init, step, action, model, kernel) in [
    ("initNobodyQueued", "mutantActorReadsNobody", None, "TheActor Missing", "TheActor DeadLetters"),
    ("initNobodyQueued", "mutantForwardPassesNobody", None, "TheFunction Missing", "TheFunction DeadLetters"),
    (
      "initNobodyQueued",
      "mutantUnhandledNamesNobody",
      None,
      "TheUnhandledMessage Missing",
      "TheUnhandledMessage DeadLetters",
    ),
    ("initNobodyQueued", "mutantAnswerIsLost", None, "Unread Missing", "TheAnswer DeadLetters"),
    ("initStopped", "mutantDeadLetterNamesNobody", None, "TheDeadLetter Missing", "TheDeadLetter DeadLetters"),
    ("initStopped", "mutantFunctionGetsDeadLetters", None, "TheFunction DeadLetters", "TheFunction Missing"),
    ("initAskerStashed", "stepForgetfulStash", Some("readSender"), "TheActor DeadLetters", "TheActor TheAsker"),
  ] {
    let steps = if action.is_some() { 2 } else { 1 };
    let log = replay("message_sender_mutants", init, step, 1, steps);
    let expected = (action.unwrap_or(step).to_string(), "shown", model.to_string(), kernel.to_string());
    assert_eq!(log.differences, [expected], "{step}: the action, the field, and both readings");
  }
}
