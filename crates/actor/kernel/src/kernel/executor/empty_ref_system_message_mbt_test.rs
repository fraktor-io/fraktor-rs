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

//! Replays `specs/boundary/empty_ref_system_message_boundary.qnt` on a real
//! [`Executor`](crate::kernel::executor::Executor): what a reference that names
//! no actor (#2572) and dead letters (#3241) do with a system message.
//!
//! `send` sends the message to `target`: the reference that `/user/nobody`
//! resolves to, or dead letters.
//! The notices are read from the function reference that watches, and the letters
//! from the event stream.

use std::{boxed::Box, format, io, string::ToString};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use super::{notification, Fixture, Seen};
use crate::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError},
  dispatch::{Failure, RestartCause, SystemMessage},
  tests::{assert_all_rejected, pick_value, rejected_as_named},
};

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/empty_ref_system_message_boundary.qnt";
const MAIN: &str = "empty_ref_system_message_boundary";
const SEED: &str = "0x2572";
const SAMPLES: usize = 20;
const STEPS: usize = 12;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Kind {
  NotSent,
  Create,
  Suspend,
  Resume,
  Recreate,
  Failed,
  Supervise,
  Terminate,
  DeathWatchNotification,
  Watch,
  Unwatch,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Party {
  Nobody,
  DeadLetters,
  EmptyRef,
  OtherRef,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Form {
  NoLetter,
  Plain,
  Suppressed,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Letter {
  form: Form,
  sender: Party,
  recipient: Party,
}

const NO_LETTER: Letter = Letter { form: Form::NoLetter, sender: Party::Nobody, recipient: Party::Nobody };

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Received {
  target: Party,
  kind: Kind,
  watchee: Party,
  watcher: Party,
  notices: usize,
  letter: Letter,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Observed {
  state: Received,
}

const NOT_SENT: Received = Received {
  target: Party::Nobody,
  kind: Kind::NotSent,
  watchee: Party::Nobody,
  watcher: Party::Nobody,
  notices: 0,
  letter: NO_LETTER,
};

struct EmptyReferenceDriver {
  fixture: Fixture,
  nobody: ActorRef,
  /// Watches, and stands for the actor that another message names.
  other: ActorRef,
  received: Received,
}

impl Default for EmptyReferenceDriver {
  fn default() -> Self {
    let fixture = Fixture::new();
    let (nobody, other) = (fixture.nobody(), fixture.watcher());
    Self { fixture, nobody, other, received: NOT_SENT }
  }
}

impl EmptyReferenceDriver {
  fn handle(&self, party: Party) -> Result<ActorRef> {
    match party {
      | Party::EmptyRef => Ok(self.nobody.clone()),
      | Party::DeadLetters => Ok(self.fixture.executor.dead_letters()),
      | Party::OtherRef => Ok(self.other.clone()),
      | Party::Nobody => Err(io::Error::other("nobody takes part").into()),
    }
  }

  fn message(&self, kind: Kind, watchee: ActorRef, watcher: ActorRef) -> Result<SystemMessage> {
    let other = self.other.clone();
    Ok(match kind {
      | Kind::NotSent => return Err(io::Error::other("no step sends nothing").into()),
      | Kind::Create => SystemMessage::Create { failure: None },
      | Kind::Suspend => SystemMessage::Suspend,
      | Kind::Resume => SystemMessage::Resume { cause: None },
      | Kind::Recreate => SystemMessage::Recreate { cause: RestartCause::new(ActorError::message("restart")) },
      | Kind::Failed => SystemMessage::failed(Box::new(Failure::new(other, ActorError::message("failed")))),
      | Kind::Supervise => SystemMessage::Supervise { child: other, is_async: false },
      | Kind::Terminate => SystemMessage::Terminate,
      | Kind::DeathWatchNotification => notification(&other),
      | Kind::Watch => SystemMessage::Watch { watchee, watcher },
      | Kind::Unwatch => SystemMessage::Unwatch { watchee, watcher },
    })
  }

  fn party(&self, handle: &ActorRef) -> Party {
    if *handle == self.nobody {
      Party::EmptyRef
    } else if *handle == self.fixture.executor.dead_letters() {
      Party::DeadLetters
    } else {
      Party::OtherRef
    }
  }

  /// Reads the one letter that the message `kind` led to.
  fn letter(&self, kind: Kind) -> Letter {
    let (form, payload, sender, recipient) = match self.fixture.seen_before_a_plain_message(&self.nobody).as_slice() {
      | [] => return NO_LETTER,
      | [Seen::Dead(payload, sender, recipient)] => {
        (Form::Plain, payload.clone(), self.party(sender), self.party(recipient))
      },
      | [Seen::Suppressed(payload, sender, recipient)] => {
        (Form::Suppressed, payload.clone(), self.party(sender), self.party(recipient))
      },
      | more => panic!("one message led to {more:?}"),
    };
    // The answer to a `Watch` by one of the two references is itself a message to nobody.
    let sent = if kind == Kind::Watch { Kind::DeathWatchNotification } else { kind };
    assert_eq!(payload, format!("{sent:?}"), "the letter carries the message that was sent");
    Letter { form, sender, recipient }
  }
}

impl ReplayDriver for EmptyReferenceDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "init" {
      *self = Self::default();
      return Ok(());
    }
    let (target, kind) = (pick_value(step, "target")?, pick_value(step, "kind")?);
    let (watchee, watcher) = (pick_value(step, "watchee")?, pick_value(step, "watcher")?);
    let ended = self.handle(watchee)?;
    let message = self.message(kind, ended.clone(), self.handle(watcher)?)?;
    self.fixture.executor.send_system_message(&self.handle(target)?, message);
    let notices = self.fixture.take_notices();
    assert!(notices.iter().all(|notice| *notice == ended), "{notices:?} do not name {ended:?}");
    self.received = Received { target, kind, watchee, watcher, notices: notices.len(), letter: self.letter(kind) };
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(Observed { state: self.received })
  }
}

impl Driver for EmptyReferenceDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<EmptyReferenceDriver> for Observed {
  fn from_driver(driver: &EmptyReferenceDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Plays the walks of the model that take `step`.
fn replay<D>(step: &str, mode: ReplayMode, driver: D) -> Result
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let config = Config {
    test_name: format!("empty_ref_system_message {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: None,
      step: (step != "step").then(|| step.to_string()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

fn assert_matches_the_model(mode: ReplayMode) {
  if let Err(error) = replay("step", mode, EmptyReferenceDriver::default()) {
    panic!("{error:#}");
  }
}

/// Each walk below breaks one rule. The replay must stop at the step that breaks
/// it, and only on what became of the message.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  type Differs = fn(&Observed, &Observed) -> bool;
  const fn suppressed(recipient: Party) -> Letter {
    Letter { form: Form::Suppressed, sender: Party::DeadLetters, recipient }
  }
  const fn watch(target: Party, watchee: Party) -> (Party, Kind, Party) {
    (target, Kind::Watch, watchee)
  }
  let controls: [(&str, &str, Differs); 6] = [
    ("mutantStepSwapsTheEnds", "mutantSwapsTheEnds", |model, rust| {
      let right = suppressed(Party::EmptyRef);
      let swapped = Letter { sender: right.recipient, recipient: right.sender, ..right };
      (model.state.kind, model.state.letter, rust.state.letter) == (Kind::Terminate, swapped, right)
    }),
    ("mutantStepDropsTheNotification", "mutantDropsTheNotification", |model, rust| {
      let right = suppressed(model.state.target);
      (model.state.kind, model.state.letter, rust.state.letter) == (Kind::DeathWatchNotification, NO_LETTER, right)
    }),
    ("mutantStepPublishesTheRest", "mutantPublishesTheRest", |model, rust| {
      let plain = Letter { form: Form::Plain, sender: model.state.target, recipient: model.state.target };
      (model.state.letter, rust.state.letter) == (plain, NO_LETTER)
    }),
    ("mutantStepAnswersForAnother", "mutantAnswersForAnother", |model, rust| {
      let sent = (model.state.target, model.state.kind, model.state.watchee);
      (sent, model.state.notices, rust.state.notices) == (watch(Party::EmptyRef, Party::OtherRef), 1, 0)
    }),
    ("mutantStepInheritsTheAnswer", "mutantInheritsTheAnswer", |model, rust| {
      let sent = (model.state.target, model.state.kind, model.state.watchee);
      (sent, model.state.notices, rust.state.notices) == (watch(Party::DeadLetters, Party::OtherRef), 0, 1)
    }),
    ("mutantStepAnswersForItself", "mutantAnswersForItself", |model, rust| {
      let sent = (model.state.target, model.state.kind, model.state.watchee);
      (sent, model.state.notices, rust.state.notices) == (watch(Party::DeadLetters, Party::DeadLetters), 1, 0)
    }),
  ];
  assert_all_rejected(controls.into_iter().map(|(walk, at, differs)| {
    rejected_as_named(walk, EmptyReferenceDriver::default(), Some(at), differs, |observed| replay(walk, mode, observed))
  }));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn empty_ref_system_message_matches_quint_spec() {
  assert_matches_the_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn empty_ref_system_message_rejects_each_mutant() {
  assert_rejects_each_mutant(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
fn empty_ref_system_message_matches_the_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn empty_ref_system_message_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
