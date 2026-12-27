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

//! Replays the classic stash protocol traces on a real actor.

// Checked against Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f).

// The send step enqueues the entire original sequence before running the actor.
// run_until_idle advances all receives, so replay compares each delivery against
// the corresponding trace step in order. Stash and behaviour changes happen
// inside a delivery and are observed through the next delivery.
use std::{
  mem,
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use serde::Deserialize;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Mode {
  Greeting,
  Greeted,
  Closed,
  Open,
}

struct StashingActor {
  initial: Mode,
  deliveries: Arc<Mutex<Vec<Delivery>>>,
}

impl StashingActor {
  fn deliver(&self, mode: Mode, ctx: &mut ActorContext<'_>, message: Message) {
    let text = message.downcast_ref::<String>().expect("classic stash command");
    self.deliveries.lock().unwrap().push(Delivery { mode, text: text.clone() });
    match (mode, text.as_str()) {
      | (Mode::Greeting, "hello") => self.switch(ctx, Mode::Greeted),
      | (Mode::Closed, "open") => self.switch(ctx, Mode::Open),
      | (Mode::Open, "close") => {
        ctx.unstash_all();
        ctx.pop_behavior();
      },
      | (Mode::Greeted, _) | (Mode::Open, "write") | (Mode::Closed, "done") => {},
      | _ => ctx.stash(),
    }
  }

  fn switch(&self, ctx: &mut ActorContext<'_>, mode: Mode) {
    ctx.unstash_all();
    let actor = Self { initial: self.initial, deliveries: self.deliveries.clone() };
    ctx.change_behavior(move |ctx, message| {
      actor.deliver(mode, ctx, message);
      Ok(())
    });
  }
}

impl Actor for StashingActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.deliver(self.initial, ctx, message);
    Ok(())
  }
}

fn deliver(initial: Mode, inputs: &[String]) -> Vec<Delivery> {
  let mut system = ActorSystem::new("ClassicStashProtocol", Arc::new(ChannelBoundary::new()));
  let deliveries = Arc::new(Mutex::new(Vec::new()));
  let seen = deliveries.clone();
  let actor = system.actor_of(Props::new(move || StashingActor { initial, deliveries: seen.clone() }));
  for input in inputs {
    actor.tell(input.clone(), system.dead_letters());
  }
  system.run_until_idle();
  let mut journal = deliveries.lock().unwrap();
  mem::take(&mut *journal)
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Delivery {
  mode: Mode,
  text: String,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  queued: Vec<String>,
  history: Vec<Delivery>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Runs {
  stash_messages_test: Option<Vec<Step>>,
  support_protocols_test: Option<Vec<Step>>,
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  delivery: usize,
  expected: Delivery,
  observed: Option<Delivery>,
}

fn replay(fixture: &str, run: &str) -> Result<(), Divergence> {
  let traces: Runs = itf::from_str(fixture).unwrap();
  let trace = match run {
    | "stashMessagesTest" => traces.stash_messages_test,
    | "supportProtocolsTest" => traces.support_protocols_test,
    | _ => panic!("unknown run {run}"),
  }
  .unwrap_or_else(|| panic!("missing run {run}"));
  let (init, steps) = trace.split_first().unwrap();
  assert_eq!(init.action, "init");
  assert!(init.queued.is_empty() && init.history.is_empty());
  let (send, receives) = steps.split_first().unwrap();
  let initial = match send.action.as_str() {
    | "sendGreetings" => Mode::Greeting,
    | "sendProtocol" => Mode::Closed,
    | action => panic!("{run}: unexpected send action {action}"),
  };
  assert!(send.history.is_empty());
  let observed = deliver(initial, &send.queued);
  for (index, step) in receives.iter().enumerate() {
    assert_eq!(step.action, "receiveNext(\"none\")");
    assert_eq!(step.history.len(), index + 1);
    let expected = step.history.last().unwrap();
    if observed.get(index) != Some(expected) {
      return Err(Divergence {
        delivery: index + 1,
        expected: expected.clone(),
        observed: observed.get(index).cloned(),
      });
    }
  }
  assert_eq!(observed.len(), receives.len(), "{run}: extra deliveries");
  Ok(())
}

const POSITIVE: &str = include_str!("classic_stash_protocol_traces.json");

#[test]
fn stashes_messages() {
  assert_eq!(replay(POSITIVE, "stashMessagesTest"), Ok(()));
}

#[test]
fn supports_protocols() {
  assert_eq!(replay(POSITIVE, "supportProtocolsTest"), Ok(()));
}

#[test]
fn rejects_delivery_to_the_greeting_behavior() {
  assert_eq!(
    replay(include_str!("classic_stash_protocol_stale_traces.json"), "stashMessagesTest"),
    Err(Divergence {
      delivery: 3,
      expected: Delivery { mode: Mode::Greeting, text: "bye".into() },
      observed: Some(Delivery { mode: Mode::Greeted, text: "bye".into() }),
    }),
  );
}

#[test]
fn rejects_reinsertion_after_the_mailbox_backlog() {
  assert_eq!(
    replay(include_str!("classic_stash_protocol_append_traces.json"), "supportProtocolsTest"),
    Err(Divergence {
      delivery: 5,
      expected: Delivery { mode: Mode::Closed, text: "write".into() },
      observed: Some(Delivery { mode: Mode::Closed, text: "open".into() }),
    }),
  );
}
