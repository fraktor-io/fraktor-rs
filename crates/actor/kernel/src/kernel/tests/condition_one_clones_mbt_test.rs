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

//! Replays `crates/actor/kernel/specs/impl/condition_one_clones_impl.qnt` call by
//! call on an actor system (#1158), reading the handles a message holds
//! from the strong counts between the calls.
//!
//! Each section of a walk is one message to a `Probe` actor, from the asker or
//! from nobody. The section's path is set up before its send. `Wins` needs the
//! actor idle. `Queued` needs a run already reserved, so a primer message from
//! another sender reserves it. `Refused` needs the actor stopped. `send` is
//! `tell`, and `deliver` runs the system until it is idle.
//!
//! After every step the replay compares these fields:
//! - `path`, read from the system: a stopped actor refuses, a send that
//!   reserved a run (the mailbox gained a strong handle) wins, and any other
//!   send is queued.
//! - `live`, the handles the section's message holds: the growth of the
//!   strong counts of the asker, the dead letters, and the recipient and its
//!   mailbox since the section began, less the runs a primer still holds.
//! - `sections`, the sections finished before the current one: the section
//!   messages the actor received, plus the ones sent to it once stopped.
//!
//! `pc`, `clones`, `upgrades` and `seen` are not compared. `pc` counts the
//! spec's steps inside a call. `clones` and `upgrades` also count the clones
//! and walks back a call makes and drops before it returns, which no strong
//! count read between calls can see. `scripts/condition_one_coverage.py` counts
//! those per message from an instrumented run; comparing them per step is
//! #1291. `seen` is the contract of the message's sender, which
//! `message_sender_contract.qnt` replays through the public API.

extern crate std;

use alloc::{
  format,
  rc::Rc,
  string::{String, ToString},
  vec::Vec,
};
use core::cell::RefCell;
use std::{
  collections::BTreeSet,
  io,
  sync::atomic::{AtomicUsize, Ordering},
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  message::Message,
  sync::Arc,
  tests::ChannelBoundary,
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/condition_one_clones_impl.qnt";
const SEED: &str = "0x985";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum ModelPath {
  Queued,
  Wins,
  Refused,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Origin {
  Nobody,
  Asker,
}

/// Counts the messages of the sections and of the primers it receives.
#[derive(Clone, Default)]
struct Probe {
  sections: Arc<AtomicUsize>,
  primers: Arc<AtomicUsize>,
}

impl Actor for Probe {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<u8>() {
      self.primers.fetch_add(1, Ordering::SeqCst);
    } else {
      self.sections.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
  }
}

struct Scene {
  system: ActorSystem,
  probe: Probe,
  target: ActorRef,
  asker: ActorRef,
  primer: ActorRef,
  /// Who sends the message of the current section.
  origin: Origin,
  /// The handles there were when the current section began, before its primer.
  start: usize,
  primers_sent: usize,
  refused: usize,
  finished_before: usize,
  path: Option<ModelPath>,
}

impl Scene {
  fn new() -> Self {
    let setup = ActorSystemSetup::empty().and(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
    let mut system = ActorSystem::with_setup("ConditionOneReplay", Arc::new(ChannelBoundary::new()), setup);
    let probe = Probe::default();
    let target = Self::target(&mut system, &probe);
    let asker = system.function_ref("asker", |_: Option<&ActorRef>, _: Message| {});
    let primer = system.function_ref("primer", |_: Option<&ActorRef>, _: Message| {});
    Self {
      system,
      probe,
      target,
      asker,
      primer,
      origin: Origin::Nobody,
      start: 0,
      primers_sent: 0,
      refused: 0,
      finished_before: 0,
      path: None,
    }
  }

  fn target(system: &mut ActorSystem, probe: &Probe) -> ActorRef {
    let probe = probe.clone();
    let target = system.actor_of(Props::new(move || probe.clone()));
    system.run_until_idle();
    target
  }

  /// Returns how many handles there are that a message can hold.
  fn handles(&self) -> usize {
    [&self.asker, &self.system.dead_letters(), &self.target].map(ActorRef::handle_strong_count).iter().sum::<usize>()
      + self.target.mailbox_strong_count()
  }

  fn finished(&self) -> usize {
    self.probe.sections.load(Ordering::SeqCst) + self.refused
  }

  fn pending_primers(&self) -> usize {
    self.primers_sent - self.probe.primers.load(Ordering::SeqCst)
  }

  /// Sets up the next section: stops the actor for a refusal, takes a new one
  /// after it, and has a primer reserve the run for a queued send.
  fn begin(&mut self, path: ModelPath, origin: Origin) {
    self.finished_before = self.finished();
    let stopped = self.target.is_terminated();
    if path == ModelPath::Refused && !stopped {
      self.system.stop(&self.target);
      self.system.run_until_idle();
    } else if path != ModelPath::Refused && stopped {
      self.target = Self::target(&mut self.system, &self.probe);
    }
    self.start = self.handles();
    if path == ModelPath::Queued {
      self.target.tell(0_u8, self.primer.clone());
      self.primers_sent += 1;
    }
    self.origin = origin;
    self.path = None;
  }

  fn send(&mut self) {
    let stopped = self.target.is_terminated();
    let runs_before = self.target.mailbox_strong_count();
    let sender = match self.origin {
      | Origin::Nobody => self.target.no_sender(),
      | Origin::Asker => self.asker.clone(),
    };
    self.target.tell(1_u32, sender);
    if stopped {
      self.refused += 1;
    }
    self.path = Some(if stopped {
      ModelPath::Refused
    } else if self.target.mailbox_strong_count() > runs_before {
      ModelPath::Wins
    } else {
      ModelPath::Queued
    });
  }

  /// The section's path as the system shows it: before the send, the state
  /// the section was set up in.
  fn observed_path(&self) -> ModelPath {
    self.path.unwrap_or_else(|| {
      if self.target.is_terminated() {
        ModelPath::Refused
      } else if self.pending_primers() > 0 {
        ModelPath::Queued
      } else {
        ModelPath::Wins
      }
    })
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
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
  path: ModelPath,
  live: usize,
  sections: usize,
  /// Set in what the kernel shows, not in a state of the model.
  #[serde(skip)]
  log: Option<Rc<RefCell<Log>>>,
}

impl Observed {
  fn fields(&self) -> [(&'static str, String); 3] {
    [("path", format!("{:?}", self.path)), ("live", self.live.to_string()), ("sections", self.sections.to_string())]
  }
}

impl PartialEq for Observed {
  /// Notes the first difference of a walk and lets the replay go on, so that
  /// the test can name it.
  fn eq(&self, other: &Self) -> bool {
    let (model, kernel) = if self.log.is_none() { (self, other) } else { (other, self) };
    let mut log = kernel.log.as_ref().expect("the kernel's side has the log").borrow_mut();
    let differing = model.fields().into_iter().zip(kernel.fields()).find(|(model, kernel)| model.1 != kernel.1);
    if let (Some(((field, expected), (_, actual))), false) = (differing, log.differs) {
      let action = log.action.clone();
      log.differs = true;
      log.differences.push((action, field, expected, actual));
    }
    true
  }
}

#[derive(Default)]
struct ClonesDriver {
  scene: Option<Scene>,
  log: Rc<RefCell<Log>>,
}

impl ClonesDriver {
  fn scene(&mut self) -> &mut Scene {
    self.scene.as_mut().expect("a walk begins with a scene")
  }

  fn begin(&mut self, path: ModelPath, origin: Origin) {
    self.scene.insert(Scene::new()).begin(path, origin);
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> quint_connect::Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for ClonesDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> quint_connect::Result {
    let action = step.action_taken();
    {
      let mut log = self.log.borrow_mut();
      log.actions.insert(action.into());
      log.action = action.into();
      log.differs &= !action.starts_with("init");
    }
    match action {
      | "init" => self.begin(pick(step, "p")?, pick(step, "from")?),
      | "initQueuedFromNobody" => self.begin(ModelPath::Queued, Origin::Nobody),
      | "initQueued" => self.begin(ModelPath::Queued, Origin::Asker),
      | "initWins" => self.begin(ModelPath::Wins, Origin::Asker),
      | "nextSection" => {
        let (path, origin) = (pick(step, "p")?, pick(step, "from")?);
        self.scene().begin(path, origin);
      },
      | "send" | "mutantSendHoldsTheDeadLetters" | "mutantSendHoldsTheRecipient" => self.scene().send(),
      | "deliver" | "mutantDeliverKeepsTheRun" => self.scene().system.run_until_idle(),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> quint_connect::Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ClonesDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> quint_connect::Result {
    ReplayDriver::step(self, step)
  }
}

impl State<ClonesDriver> for Observed {
  fn from_driver(driver: &ClonesDriver) -> quint_connect::Result<Self> {
    let scene = driver.scene.as_ref().expect("a walk begins with a scene");
    Ok(Self {
      path: scene.observed_path(),
      live: scene.handles() - scene.start - scene.pending_primers(),
      sections: scene.finished_before,
      log: Some(Rc::clone(&driver.log)),
    })
  }
}

/// Plays walks of `main` from `init` by `step` on the kernel.
fn replay(main: &str, init: &str, step: &str, samples: usize, steps: usize) -> Log {
  let driver = ClonesDriver::default();
  let log = Rc::clone(&driver.log);
  let config = Config {
    test_name: format!("condition_one_clones {init} {step}"),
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
fn condition_one_clones_match_quint_spec() {
  let log = replay("condition_one_clones", "init", "call", 100, 20);
  assert_eq!(log.differences, Vec::<Difference>::new());
  let actions = ["init", "send", "deliver", "nextSection"];
  assert_eq!(log.actions, actions.map(String::from).into(), "the walks take every action");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn condition_one_clones_rejects_each_mutant() {
  for (init, step, action, model, kernel) in [
    ("initQueuedFromNobody", "mutantSendHoldsTheDeadLetters", "mutantSendHoldsTheDeadLetters", "1", "0"),
    ("initQueued", "mutantSendHoldsTheRecipient", "mutantSendHoldsTheRecipient", "2", "1"),
    ("initWins", "callKeepingTheRun", "mutantDeliverKeepsTheRun", "1", "0"),
  ] {
    let steps = if step == action { 1 } else { 2 };
    let log = replay("condition_one_clones_mutants", init, step, 1, steps);
    let expected = (action.to_string(), "live", model.to_string(), kernel.to_string());
    assert_eq!(log.differences, [expected], "{step}: the action, the field, and both counts");
  }
}
