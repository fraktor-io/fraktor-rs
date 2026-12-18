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

//! Replays `crates/fraktor-actor/specs/condition_one_clones.qnt` call by
//! call on an actor system (#1158), reading the handles a message holds
//! from the strong counts between the calls.
//!
//! Each section of a run is one message from the system's dead letters to a
//! `Probe` actor. The section's path is set up before its send. `Wins` needs
//! the actor idle. `Queued` needs a run already reserved, so a primer message
//! from another sender reserves it. `Refused` needs the actor stopped. `send`
//! is `tell` with a clone of the sender, and `deliver` runs the system until
//! it is idle.
//!
//! After every step the replay compares these fields:
//! - `path`, read from the system: a stopped actor refuses, a send that
//!   reserved a run (the mailbox gained a strong handle) wins, and any other
//!   send is queued.
//! - `live`, the handles the section's message holds: the growth of the
//!   strong counts of the sender's path and endpoint and of the recipient's
//!   path and mailbox since the section began, less the runs a primer still
//!   holds.
//! - `sections`, the sections finished before the current one: the section
//!   messages the actor received, plus the ones sent to it once stopped.
//!
//! `pc`, `clones` and `upgrades` are not compared. `pc` counts the spec's
//! steps inside a call. `clones` and `upgrades` also count the clones and
//! walks back a call makes and drops before it returns, which no strong count
//! read between calls can see. `scripts/condition_one_coverage.py` counts
//! those per message from an instrumented run; comparing them per step is
//! #1291.

extern crate std;

use alloc::{
  format,
  string::{String, ToString},
  vec::Vec,
};
use std::sync::atomic::{AtomicUsize, Ordering};

use serde::{de::IgnoredAny, Deserialize};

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

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum ModelPath {
  Queued,
  Wins,
  Refused,
}

/// A step of a fixture, field for field; a field the spec adds fails the
/// replay until it is observed here.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
  action: String,
  path: ModelPath,
  live: i64,
  sections: i64,
  #[serde(rename = "pc")]
  _pc: IgnoredAny,
  #[serde(rename = "clones")]
  _clones: IgnoredAny,
  #[serde(rename = "upgrades")]
  _upgrades: IgnoredAny,
}

/// The first field of the first step where the system departs from the model:
/// step, action, field, expected, actual.
type Difference = (usize, String, &'static str, String, String);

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

/// The strong counts of the handles a section's message can hold.
#[derive(Clone, Copy)]
struct Counts {
  sender_path: usize,
  sender_endpoint: usize,
  target_path: usize,
  target_mailbox: usize,
}

impl Counts {
  fn of(target: &ActorRef, sender: &ActorRef) -> Self {
    Self {
      sender_path: sender.path_strong_count(),
      sender_endpoint: sender.endpoint_strong_count(),
      target_path: target.path_strong_count(),
      target_mailbox: target.mailbox_strong_count(),
    }
  }

  fn total(self) -> i64 {
    [self.sender_path, self.sender_endpoint, self.target_path, self.target_mailbox]
      .into_iter()
      .map(|count| i64::try_from(count).expect("a strong count fits i64"))
      .sum()
  }
}

struct Replay {
  system: ActorSystem,
  probe: Probe,
  target: ActorRef,
  sender: ActorRef,
  primer: ActorRef,
  /// The counts when the current section began, before its primer.
  start: Counts,
  primers_sent: usize,
  refused: usize,
  finished_before: usize,
  path: Option<ModelPath>,
}

impl Replay {
  fn new() -> Self {
    let setup = ActorSystemSetup::empty().and(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
    let mut system = ActorSystem::with_setup("ConditionOneReplay", Arc::new(ChannelBoundary::new()), setup);
    let probe = Probe::default();
    let actor = probe.clone();
    let target = system.actor_of(Props::new(move || actor.clone()));
    let primer = system.function_ref("primer", |_: Option<&ActorRef>, _: Message| {});
    system.run_until_idle();
    let sender = system.dead_letters();
    let start = Counts::of(&target, &sender);
    Self { system, probe, target, sender, primer, start, primers_sent: 0, refused: 0, finished_before: 0, path: None }
  }

  fn finished(&self) -> usize {
    self.probe.sections.load(Ordering::SeqCst) + self.refused
  }

  fn pending_primers(&self) -> usize {
    self.primers_sent - self.probe.primers.load(Ordering::SeqCst)
  }

  /// Sets up the next section: stops the actor for a refusal, and has a
  /// primer reserve the run for a queued send.
  fn begin(&mut self, path: ModelPath) {
    self.finished_before = self.finished();
    if path == ModelPath::Refused && !self.target.is_terminated() {
      self.system.stop(&self.target);
      self.system.run_until_idle();
    }
    self.start = Counts::of(&self.target, &self.sender);
    if path == ModelPath::Queued {
      self.target.tell(0_u8, self.primer.clone());
      self.primers_sent += 1;
    }
    self.path = None;
  }

  fn send(&mut self) {
    let stopped = self.target.is_terminated();
    let runs_before = self.target.mailbox_strong_count();
    self.target.tell(1_u32, self.sender.clone());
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

  fn take(&mut self, action: &str) {
    match action {
      | "initWins" | "nextWins" => self.begin(ModelPath::Wins),
      | "initQueued" | "nextQueued" => self.begin(ModelPath::Queued),
      | "initRefused" | "nextRefused" => self.begin(ModelPath::Refused),
      | "send" => self.send(),
      | "deliver" => self.system.run_until_idle(),
      | action => panic!("unrecognized action {action}"),
    }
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

  fn live(&self) -> i64 {
    let pending = i64::try_from(self.pending_primers()).expect("a primer count fits i64");
    Counts::of(&self.target, &self.sender).total() - self.start.total() - pending
  }

  fn observe(&self) -> [(&'static str, String); 3] {
    [
      ("path", format!("{:?}", self.observed_path())),
      ("live", self.live().to_string()),
      ("sections", self.finished_before.to_string()),
    ]
  }
}

impl Drop for Replay {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

fn compared(step: &Step) -> [(&'static str, String); 3] {
  [("path", format!("{:?}", step.path)), ("live", step.live.to_string()), ("sections", step.sections.to_string())]
}

/// Replays one run and returns its first difference.
fn replay(steps: &[Step]) -> Result<(), Difference> {
  let mut replay = Replay::new();
  for (index, step) in steps.iter().enumerate() {
    replay.take(&step.action);
    let differing = compared(step).into_iter().zip(replay.observe()).find(|(model, actual)| model.1 != actual.1);
    if let Some(((field, expected), (_, actual))) = differing {
      return Err((index, step.action.clone(), field, expected, actual));
    }
  }
  Ok(())
}

/// The runs of a fixture; a mutant's fixture holds only the runs it changes.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Traces {
  #[serde(default)]
  wins_sections_test: Vec<Step>,
  #[serde(default)]
  queued_section_test: Vec<Step>,
  #[serde(default)]
  refused_sections_test: Vec<Step>,
  #[serde(default)]
  every_path_test: Vec<Step>,
}

fn traces(fixture: &str) -> Traces {
  itf::from_str(fixture).expect("decode the traces")
}

#[test]
fn condition_one_clones_replays_every_run_call_by_call() {
  let traces = traces(include_str!("../../../../fraktor-actor/tests/condition_one_clones_traces.json"));
  for (run, steps) in [
    ("winsSectionsTest", traces.wins_sections_test),
    ("queuedSectionTest", traces.queued_section_test),
    ("refusedSectionsTest", traces.refused_sections_test),
    ("everyPathTest", traces.every_path_test),
  ] {
    assert!(!steps.is_empty(), "{run} has steps");
    if let Err(difference) = replay(&steps) {
      panic!("{run}: {difference:?}");
    }
  }
}

#[test]
fn condition_one_clones_rejects_a_queued_envelope_that_holds_its_recipient() {
  let traces =
    traces(include_str!("../../../../fraktor-actor/tests/condition_one_clones_retained_recipient_traces.json"));
  let difference = replay(&traces.queued_section_test).unwrap_err();
  assert_eq!(
    difference,
    (1, String::from("send"), "live", String::from("4"), String::from("2")),
    "a queued envelope holds its sender and not its recipient"
  );
}

#[test]
fn condition_one_clones_rejects_a_run_that_is_never_dropped() {
  let traces = traces(include_str!("../../../../fraktor-actor/tests/condition_one_clones_leaked_run_traces.json"));
  let difference = replay(&traces.wins_sections_test).unwrap_err();
  assert_eq!(
    difference,
    (2, String::from("deliver"), "live", String::from("1"), String::from("0")),
    "the run a winning send reserved is dropped once it has delivered"
  );
}
