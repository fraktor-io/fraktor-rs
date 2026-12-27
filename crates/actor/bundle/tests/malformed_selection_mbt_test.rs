// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the walks of `../kernel/specs/interface/malformed_selection_contract.qnt` on real actor
//! systems (#3040).

use std::{
  cell::RefCell,
  collections::BTreeSet,
  fmt, io, mem,
  rc::Rc,
  sync::{Arc, Mutex, PoisonError},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_selection::{ActorSelectionMessage, InvalidSelectionElementError, SelectionPathElement},
    actor_system::ActorSystem,
    dead_letter::DeadLetter,
    supervision::{ActorError, Directive, SupervisorStrategy},
    Actor, ActorContext, ActorIdentity, Identify, Props,
  },
  event::EventClass,
  message::Message,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

const SPEC: &str = "../kernel/specs/interface/malformed_selection_contract.qnt";
const SEED: &str = "0x3040";
const SAMPLES: usize = 60;
const STEPS: usize = 5;

/// The first element of a selection.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Head {
  Child,
  Nobody,
  BadUid,
  Separator,
}

/// What follows the first element.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Rest {
  #[serde(rename = "NoRest")]
  End,
  #[serde(rename = "NobodyRest")]
  Nobody,
  #[serde(rename = "BadUidRest")]
  BadUid,
  #[serde(rename = "SeparatorRest")]
  Separator,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Payload {
  Ping,
  Identify,
}

/// Where a selection ended.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Outcome {
  NothingSent,
  Reached,
  DeadLetter,
  AnsweredNobody,
  Dropped,
  FailedOnUid,
  FailedOnSeparator,
}

/// What an observer sees: the fields of `State` in the model but the selection itself.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Seen {
  outcome: Outcome,
  sent: usize,
  failures: usize,
}

impl Seen {
  fn differences(&self, system: &Self) -> Vec<&'static str> {
    [
      ("outcome", self.outcome == system.outcome),
      ("sent", self.sent == system.sent),
      ("failures", self.failures == system.failures),
    ]
    .into_iter()
    .filter_map(|(field, agrees)| (!agrees).then_some(field))
    .collect()
  }
}

/// The outcomes that the actors of a system noted since the last look.
#[derive(Clone, Default)]
struct Notes(Arc<Mutex<Vec<Outcome>>>);

impl Notes {
  fn add(&self, outcome: Outcome) {
    self.0.lock().unwrap_or_else(PoisonError::into_inner).push(outcome);
  }

  fn take(&self) -> Vec<Outcome> {
    mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
  }
}

/// Notes each message that ends a selection.
struct Noter(Notes);

impl Actor for Noter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(identity) = message.downcast_ref::<ActorIdentity>() {
      self.0.add(if identity.actor_ref().is_some() { Outcome::Reached } else { Outcome::AnsweredNobody });
    } else if message.is::<DeadLetter>() {
      self.0.add(Outcome::DeadLetter);
    } else {
      self.0.add(Outcome::Reached);
    }
    Ok(())
  }
}

/// The actor that receives the selections, with one child.
struct Receiver(Notes);

impl Actor for Receiver {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let notes = self.0.clone();
    context.actor_of(Props::new(move || Noter(notes.clone())), "child")?;
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Err(ActorError::message("a selection is no message for `receive`"))
  }
}

/// Notes why the receiver failed, and lets it go on.
struct Supervisor(Notes);

impl Actor for Supervisor {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let notes = self.0.clone();
    SupervisorStrategy::one_for_one(1000).with_decider(move |_, cause| {
      let why = cause.with_ref(|error: &InvalidSelectionElementError| match error {
        | InvalidSelectionElementError::InvalidUid(_) => Outcome::FailedOnUid,
        | InvalidSelectionElementError::PathSeparator(_) => Outcome::FailedOnSeparator,
      });
      match why {
        | Ok(Some(outcome)) => {
          notes.add(outcome);
          Directive::Resume
        },
        | _ => Directive::Escalate,
      }
    })
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let notes = self.0.clone();
    context.actor_of(Props::new(move || Receiver(notes.clone())), "receiver")?;
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct World {
  system: ActorSystem,
  receiver: ActorRef,
  asker: ActorRef,
  notes: Notes,
  /// The last selection, by its head and its rest.
  selected: String,
  seen: Seen,
}

impl World {
  fn new() -> Self {
    let notes = Notes::default();
    let mut system = ActorSystem::new("malformed-selection", Arc::new(ChannelBoundary::new()));
    let noter = notes.clone();
    let asker = system.actor_of(Props::new(move || Noter(noter.clone())));
    assert!(system.event_stream().subscribe(Some(asker.clone()), EventClass::of::<DeadLetter>()));
    let supervised = notes.clone();
    let supervisor = system
      .actor_of_named(Props::new(move || Supervisor(supervised.clone())), "supervisor")
      .expect("the supervisor starts");
    system.run_until_idle();
    let receiver = system.resolve_actor_ref(&supervisor.path().with_child("receiver"));
    let seen = Seen { outcome: Outcome::NothingSent, sent: 0, failures: 0 };
    Self { system, receiver, asker, notes, selected: String::new(), seen }
  }

  /// Tells the receiver a selection as another system would.
  fn select(&mut self, head: Head, rest: Rest, payload: Payload, fanned_out: bool) {
    let bad_uid = ["child#notanint", "child#", "child#99999999999999", "nobody#1#2"][self.seen.sent % 4];
    let separator = ["a/b", "/", "child/", "a/b#1"][self.seen.sent % 4];
    let head_text = match head {
      | Head::Child => "child",
      | Head::Nobody => "nobody",
      | Head::BadUid => bad_uid,
      | Head::Separator => separator,
    };
    let rest_text = match rest {
      | Rest::End => None,
      | Rest::Nobody => Some("nobody"),
      | Rest::BadUid => Some(bad_uid),
      | Rest::Separator => Some(separator),
    };
    let texts = [Some(head_text), rest_text].into_iter().flatten();
    let elements = texts.map(|text| SelectionPathElement::ChildName(text.to_owned())).collect();
    let message = match payload {
      | Payload::Ping => Message::new("ping"),
      | Payload::Identify => Message::new(Identify::new("who")),
    };
    self.receiver.tell(ActorSelectionMessage::new(message, elements, fanned_out), self.asker.clone());
    self.system.run_until_idle();

    let outcome = match self.notes.take().as_slice() {
      | [] => Outcome::Dropped,
      | [outcome] => *outcome,
      | more => panic!("a selection ends once, not as {more:?}"),
    };
    self.selected = format!("{head:?} {rest:?}");
    self.seen.sent += 1;
    self.seen.failures += usize::from(matches!(outcome, Outcome::FailedOnUid | Outcome::FailedOnSeparator));
    self.seen.outcome = outcome;
  }

  fn apply(&mut self, action: &str, step: &dyn StepView) -> ReplayResult {
    match action {
      | "receive" => {
        let (head, rest) = (pick(step, "pickedHead")?, pick(step, "pickedRest")?);
        self.select(head, rest, pick(step, "pickedPayload")?, pick(step, "pickedFanOut")?);
      },
      | "mutantMalformedIsDeadLetter" => {
        self.select(pick(step, "pickedHead")?, Rest::End, Payload::Ping, false);
      },
      | "mutantIdentifySkipsThePath" => {
        self.select(Head::Nobody, pick(step, "pickedRest")?, Payload::Identify, false);
      },
      | "idle" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn seen(&self) -> Seen {
    self.seen.clone()
  }

  /// A failure stays with its actor, so the system still ends as any other.
  fn end(mut self) {
    assert!(self.system.terminate_and_run().is_completed(), "the system has ended");
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("no `{name}` is picked")))?;
  Ok(T::deserialize(value.clone())?)
}

/// The first state of a walk in which the model and the system differ.
#[derive(Clone, Debug)]
struct Divergence {
  step: usize,
  action: String,
  fields: Vec<&'static str>,
  model: Seen,
  system: Seen,
}

/// The walks of one replay, each compared with a system of its own up to its first divergence.
#[derive(Default)]
struct Walks {
  current: Option<World>,
  started: usize,
  step: usize,
  action: String,
  /// The selections compared, with the outcome of each.
  compared: BTreeSet<(String, String)>,
  divergences: Vec<Divergence>,
}

impl Walks {
  fn apply(&mut self, step: &dyn StepView) -> ReplayResult {
    self.action = step.action_taken().to_owned();
    if self.action == "init" {
      self.finish();
      self.started += 1;
      self.step = 0;
      self.current = Some(World::new());
      return Ok(());
    }
    self.step += 1;
    self.current.as_mut().map_or(Ok(()), |world| world.apply(&self.action, step))
  }

  fn finish(&mut self) {
    if let Some(world) = self.current.take() {
      world.end();
    }
  }

  fn compare(&mut self, model: &Seen) {
    let Some(system) = self.current.as_ref().map(World::seen) else { return };
    if let Some(world) = &self.current {
      self.compared.insert((world.selected.clone(), format!("{:?}", system.outcome)));
    }
    let fields = model.differences(&system);
    if !fields.is_empty() {
      self.finish();
      let action = self.action.clone();
      self.divergences.push(Divergence { step: self.step, action, fields, model: model.clone(), system });
    }
  }
}

struct SelectionDriver(Rc<RefCell<Walks>>);

/// The model's state, or the walks that compare themselves with it.
#[derive(Debug)]
enum Compared {
  Model(Seen),
  Walks(WalksHandle),
}

struct WalksHandle(Rc<RefCell<Walks>>);

impl fmt::Debug for WalksHandle {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.0.borrow().divergences.fmt(f)
  }
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    #[derive(Deserialize)]
    struct Vars {
      state: Seen,
    }
    Vars::deserialize(deserializer).map(|vars| Self::Model(vars.state))
  }
}

impl PartialEq for Compared {
  /// Notes a divergence and lets the replay go on with the next walk.
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Model(model), Self::Walks(walks)) | (Self::Walks(walks), Self::Model(model)) => {
        walks.0.borrow_mut().compare(model);
        true
      },
      | _ => false,
    }
  }
}

impl State<SelectionDriver> for Compared {
  fn from_driver(driver: &SelectionDriver) -> ReplayResult<Self> {
    Ok(Self::Walks(WalksHandle(Rc::clone(&driver.0))))
  }
}

impl ReplayDriver for SelectionDriver {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    self.0.borrow_mut().apply(step)
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SelectionDriver {
  type State = Compared;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the model that take `step`.
fn replay(step: &str, mode: ReplayMode) -> Walks {
  let walks = Rc::new(RefCell::new(Walks::default()));
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("malformed_selection_contract".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let driver = SelectionDriver(Rc::clone(&walks));
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let mut walks = walks.take();
  walks.finish();
  assert_eq!(walks.started, SAMPLES, "{step}: every walk is replayed");
  walks
}

fn assert_matches_the_model(mode: ReplayMode) {
  let walks = replay("step", mode);
  assert!(walks.divergences.is_empty(), "the system left the model: {:#?}", walks.divergences);
  for (selected, outcome) in [
    ("Child End", "Reached"),
    ("Child BadUid", "FailedOnUid"),
    ("Child Separator", "FailedOnSeparator"),
    ("Nobody End", "DeadLetter"),
    ("Nobody End", "AnsweredNobody"),
    ("Nobody BadUid", "FailedOnUid"),
    ("BadUid End", "FailedOnUid"),
    ("Separator End", "FailedOnSeparator"),
    ("Separator End", "Dropped"),
  ] {
    let compared = (selected.to_owned(), outcome.to_owned());
    assert!(walks.compared.contains(&compared), "no walk compares {compared:?}: {:?}", walks.compared);
  }
}

/// Each broken action parts from the system at its own step, in the fields that it breaks.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (walk, action, accepted) in [
    ("mutantStepMalformedIsDeadLetter", "mutantMalformedIsDeadLetter", Outcome::DeadLetter),
    ("mutantStepIdentifySkipsThePath", "mutantIdentifySkipsThePath", Outcome::AnsweredNobody),
  ] {
    let walks = replay(walk, mode);
    assert!(!walks.divergences.is_empty(), "{walk}: no walk takes `{action}`");
    for Divergence { step, action: at, fields, model, system } in &walks.divergences {
      assert_eq!(at, action, "{walk}, step {step}: the action at which {model:?} parts from {system:?}");
      assert_eq!(fields, &["outcome", "failures"], "{walk}, step {step}: where {model:?} differs from {system:?}");
      assert_eq!(model.outcome, accepted, "{walk}, step {step}: what the broken model did");
      assert!(matches!(system.outcome, Outcome::FailedOnUid | Outcome::FailedOnSeparator), "{walk}, step {step}");
    }
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn malformed_selection_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn malformed_selection_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn malformed_selection_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn malformed_selection_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
