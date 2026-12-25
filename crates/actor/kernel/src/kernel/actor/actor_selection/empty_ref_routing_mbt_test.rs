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

//! Replays `specs/empty_ref_routing.qnt` on a system: what a reference that
//! names no actor does with a message (#2395).
//!
//! - `tell`: tells the reference that the path `/user/nobody` resolves to. The
//!   message comes alone, in a `DeadLetter`, in a selection, or in a selection
//!   in a `DeadLetter`.
//! - `selectNobody`: a selection of `/user/nobody`.
//!
//! The replies are read from the function reference that is the sender, and the
//! dead letters from the event stream.

use alloc::{format, string::String, vec::Vec};
use std::{io, sync::mpsc};

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_selection::ActorSelectionMessage,
    actor_system::ActorSystem,
    dead_letter::{DeadLetter, SuppressedDeadLetter},
    ActorIdentity, Identify, PoisonPill,
  },
  event::EventClass,
  message::Message,
  sync::Arc,
  tests::{assert_rejects_mutants, pick_bool, pick_value, run_mbt, ChannelBoundary, TraceMutant},
};

const SPEC: &str = "../../crates/actor/bundle/specs/interface/empty_ref_routing_contract.qnt";
const SEED: &str = "0x2438";
const SAMPLES: usize = 200;
const STEPS: usize = 12;

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct Outcome {
  answers: i64,
  dead: i64,
  suppressed: i64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Sent {
  in_dead_letter: bool,
  carriage: String,
  payload: String,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct EmptyRefRoutingState {
  sent: Sent,
  outcome: Outcome,
  last_action: String,
}

enum Seen {
  Answer,
  Dead(ActorRef),
  Suppressed(ActorRef),
}

struct EmptyRefRoutingDriver {
  system: ActorSystem,
  nobody: ActorRef,
  asker: ActorRef,
  seen: mpsc::Receiver<Seen>,
  state: EmptyRefRoutingState,
}

impl Default for EmptyRefRoutingDriver {
  fn default() -> Self {
    let mut system = ActorSystem::new("EmptyRefRouting", Arc::new(ChannelBoundary::new()));
    let (to, seen) = mpsc::channel();
    let answers = to.clone();
    let asker = system.function_ref("asker", move |_: Option<&ActorRef>, message: Message| {
      if message.downcast_ref::<ActorIdentity>().is_some_and(|identity| identity.actor_ref().is_none()) {
        answers.send(Seen::Answer).ok();
      }
    });
    let recorder = system.function_ref("recorder", move |_: Option<&ActorRef>, message: Message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        to.send(Seen::Dead(letter.recipient().clone())).ok();
      } else if let Some(letter) = message.downcast_ref::<SuppressedDeadLetter>() {
        to.send(Seen::Suppressed(letter.recipient().clone())).ok();
      }
    });
    let stream = system.event_stream();
    assert!(stream.subscribe(Some(recorder.clone()), EventClass::of::<DeadLetter>()));
    assert!(stream.subscribe(Some(recorder), EventClass::of::<SuppressedDeadLetter>()));
    let nobody = system.resolve_actor_ref(&system.guardian().path().with_child("nobody"));
    let sent = Sent { in_dead_letter: false, carriage: "direct".into(), payload: "none".into() };
    let state = EmptyRefRoutingState { sent, outcome: Outcome::default(), last_action: "init".into() };
    Self { system, nobody, asker, seen, state }
  }
}

impl EmptyRefRoutingDriver {
  fn payload(&self, name: &str) -> Result<Message> {
    let other = self.system.dead_letters();
    Ok(match name {
      | "plain" => Message::new("plain"),
      | "suppressed" => Message::new(PoisonPill),
      | "suppressedDeadLetter" => Message::new(SuppressedDeadLetter::new(PoisonPill, other.clone(), other)),
      | "deadLetter" => Message::new(DeadLetter::new("carried", other.clone(), other)),
      | "identify" => Message::new(Identify::new("who")),
      | other => return Err(io::Error::other(format!("unexpected payload `{other}`")).into()),
    })
  }

  fn message(&self, sent: &Sent) -> Result<Message> {
    let payload = self.payload(&sent.payload)?;
    let carried = if sent.carriage == "direct" {
      payload
    } else {
      Message::new(ActorSelectionMessage {
        anchor_path: self.system.guardian().path(),
        elements: Vec::new(),
        message: payload,
        sender: self.asker.clone(),
        wildcard_fan_out: sent.carriage == "fannedOut",
      })
    };
    Ok(if sent.in_dead_letter {
      Message::new(DeadLetter::from_message(carried, self.asker.clone(), self.system.dead_letters()))
    } else {
      carried
    })
  }

  /// Counts what the last message led to. Every event names the empty
  /// reference as the recipient.
  fn outcome(&self) -> Outcome {
    let mut outcome = Outcome::default();
    for seen in self.seen.try_iter() {
      match seen {
        | Seen::Answer => outcome.answers += 1,
        | Seen::Dead(recipient) => {
          assert_eq!(recipient.path(), self.nobody.path());
          outcome.dead += 1;
        },
        | Seen::Suppressed(recipient) => {
          assert_eq!(recipient.path(), self.nobody.path());
          outcome.suppressed += 1;
        },
      }
    }
    outcome
  }
}

impl ReplayDriver for EmptyRefRoutingDriver {
  type State = EmptyRefRoutingState;

  fn step(&mut self, step: &dyn StepView) -> Result<()> {
    let action = step.action_taken();
    let sent = match action {
      | "init" | "initWith" => {
        *self = Self::default();
        return Ok(());
      },
      | "tell" => {
        let sent = Sent {
          in_dead_letter: pick_bool(step, "inDeadLetter")?,
          carriage: pick_value(step, "carriage")?,
          payload: pick_value(step, "payload")?,
        };
        // What a `DeadLetter` carries has the sender of the `DeadLetter`.
        let sender = if sent.in_dead_letter { self.system.dead_letters() } else { self.asker.clone() };
        self.nobody.send_message(self.message(&sent)?, sender);
        sent
      },
      | "selectNobody" => {
        let sent = Sent { in_dead_letter: false, carriage: "selected".into(), payload: pick_value(step, "payload")? };
        let selection = self.system.actor_selection_from_string("/user/nobody");
        selection.send_message(self.payload(&sent.payload)?, self.asker.clone());
        sent
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    };
    // The dead letters are published at the send, so nothing runs the system.
    self.state = EmptyRefRoutingState { sent, outcome: self.outcome(), last_action: action.into() };
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for EmptyRefRoutingDriver {
  type State = EmptyRefRoutingState;

  fn step(&mut self, step: &Step) -> Result<()> {
    ReplayDriver::step(self, step)
  }
}

impl State<EmptyRefRoutingDriver> for EmptyRefRoutingState {
  fn from_driver(driver: &EmptyRefRoutingDriver) -> Result<Self> {
    let EmptyRefRoutingState { sent, outcome, last_action } = &driver.state;
    Ok(Self { sent: sent.clone(), outcome: outcome.clone(), last_action: last_action.clone() })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn empty_ref_routing_matches_quint_spec() {
  run_mbt(
    stringify!(empty_ref_routing_matches_quint_spec),
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    EmptyRefRoutingDriver::default(),
  );
}

fn counts(outcome: &Outcome) -> (i64, i64, i64) {
  (outcome.answers, outcome.dead, outcome.suppressed)
}

/// Each walk below breaks one rule. The replay must stop at the message that
/// the rule is about, and only on what became of it.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn empty_ref_routing_rejects_each_mutant() {
  const FIXED: &str = "action init = initWith(\"none\")";
  type Differs = fn(&EmptyRefRoutingState, &EmptyRefRoutingState) -> bool;
  let mutants: [(&str, &str, Differs); 7] = [
    ("answer-fan-out", "action init = initWith(\"answerFanOut\")", |model, rust| {
      model.sent.payload == "identify"
        && model.sent.carriage == "fannedOut"
        && counts(&model.outcome) == (1, 0, 0)
        && counts(&rust.outcome) == (0, 0, 0)
    }),
    ("publish-identify", "action init = initWith(\"publishIdentify\")", |model, rust| {
      model.sent.payload == "identify" && counts(&model.outcome) == (0, 1, 0) && counts(&rust.outcome) == (1, 0, 0)
    }),
    ("suppressed-as-dead", "action init = initWith(\"suppressedAsDead\")", |model, rust| {
      model.sent.payload == "suppressed" && counts(&model.outcome) == (0, 1, 0) && counts(&rust.outcome) == (0, 0, 1)
    }),
    ("drop-suppressed-in-dead-letter", "action init = initWith(\"dropSuppressedInDeadLetter\")", |model, rust| {
      model.sent.payload == "suppressed"
        && model.sent.in_dead_letter
        && counts(&model.outcome) == (0, 0, 0)
        && counts(&rust.outcome) == (0, 0, 1)
    }),
    ("suppress-suppressed-dead-letter", "action init = initWith(\"suppressSuppressedDeadLetter\")", |model, rust| {
      model.sent.payload == "suppressedDeadLetter"
        && counts(&model.outcome) == (0, 0, 1)
        && counts(&rust.outcome) != (0, 0, 1)
    }),
    ("publish-dead-letter-again", "action init = initWith(\"publishDeadLetterAgain\")", |model, rust| {
      model.sent.in_dead_letter
        && model.sent.carriage == "direct"
        && counts(&model.outcome) == (0, 1, 0)
        && counts(&rust.outcome) == (0, 0, 0)
    }),
    ("drop-selected", "action init = initWith(\"dropSelected\")", |model, rust| {
      model.sent.carriage != "direct" && counts(&model.outcome) == (0, 0, 0) && counts(&rust.outcome) == (0, 1, 0)
    }),
  ];
  assert_rejects_mutants(
    stringify!(empty_ref_routing_matches_quint_spec),
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &mutants.map(|(name, to, differs)| TraceMutant { name, from: FIXED, to, differs }),
    EmptyRefRoutingDriver::default,
  );
}
