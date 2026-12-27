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

//! Replays the closed mailbox routing traces on a stopped child actor.

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::{DeadLetter, SuppressedDeadLetter},
  Actor, ActorContext, Props, Terminated,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Action {
  Init,
  InitDropClosedSend,
  InitDropResentStop,
  StopChild,
  WatchClosed,
  StopClosed,
}

#[derive(Deserialize)]
struct Step {
  action: Action,
  s: ModelState,
}

#[derive(Deserialize)]
struct ModelState {
  observed: Observation,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observation {
  notices: Vec<bool>,
  letters: Vec<Letter>,
  stopped: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Letter {
  kind: String,
  suppressed: bool,
  sender: Who,
  recipient: Who,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Who {
  Child,
  DeadLetters,
  #[serde(skip_deserializing)]
  Other(String),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  closed_child_test: Vec<Step>,
  dropped_closed_watch_test: Vec<Step>,
  dropped_resent_stop_test: Vec<Step>,
}

fn traces() -> Traces {
  itf::from_str(include_str!("closed_mailbox_routing_traces.json")).expect("decode the closed mailbox traces")
}

enum Command {
  Spawn,
  Stop,
  Watch,
}

type Slot = Arc<Mutex<Option<ActorRef>>>;

struct Parent {
  child: Slot,
  notices: Arc<Mutex<Vec<bool>>>,
}

impl Parent {
  fn child(&self) -> ActorRef {
    self.child.lock().unwrap().clone().expect("the parent has spawned its child")
  }
}

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      assert_eq!(terminated.target(), &self.child());
      self.notices.lock().unwrap().push(terminated.existence_confirmed());
      return Ok(());
    }
    match message.downcast_ref::<Command>() {
      | Some(Command::Spawn) => {
        let child = context.actor_of(Props::new(|| Child), "child").expect("spawn the child");
        *self.child.lock().unwrap() = Some(child);
      },
      | Some(Command::Stop) => context.stop(&self.child()),
      | Some(Command::Watch) => {
        context.watch(&self.child())?;
      },
      | None => {},
    };
    Ok(())
  }
}

struct Child;

impl Actor for Child {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct World {
  system: ActorSystem,
  parent: ActorRef,
  sender: ActorRef,
  child: ActorRef,
  notices: Arc<Mutex<Vec<bool>>>,
  letters: Arc<Mutex<Vec<Letter>>>,
}

impl World {
  fn new() -> Self {
    let mut system = ActorSystem::new("ClosedMailboxRouting", Arc::new(ChannelBoundary::new()));
    let slot: Slot = Arc::new(Mutex::new(None));
    let notices = Arc::new(Mutex::new(Vec::new()));
    let (child, held) = (Arc::clone(&slot), Arc::clone(&notices));
    let parent = system.actor_of(Props::new(move || Parent { child: Arc::clone(&child), notices: Arc::clone(&held) }));
    let sender = system.function_ref("sender", |_: Option<&ActorRef>, _: Message| {});
    let letters = subscribe(&mut system, &slot);
    parent.tell(Command::Spawn, sender.clone());
    system.run_until_idle();
    let child = slot.lock().unwrap().clone().expect("the parent has spawned its child");
    Self { system, parent, sender, child, notices, letters }
  }

  fn apply(&mut self, action: Action) {
    let command = match action {
      | Action::Init | Action::InitDropClosedSend | Action::InitDropResentStop => return,
      | Action::StopChild | Action::StopClosed => Command::Stop,
      | Action::WatchClosed => Command::Watch,
    };
    self.parent.tell(command, self.sender.clone());
    self.system.run_until_idle();
  }

  fn observe(&self) -> Observation {
    Observation {
      notices: self.notices.lock().unwrap().clone(),
      letters: self.letters.lock().unwrap().clone(),
      stopped: self.system.is_actor_terminated(&self.child),
    }
  }
}

fn subscribe(system: &mut ActorSystem, child: &Slot) -> Arc<Mutex<Vec<Letter>>> {
  let log = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&log);
  let child = Arc::clone(child);
  let dead_letters = system.dead_letters();
  let collector = system.function_ref("dead-letter-collector", move |_: Option<&ActorRef>, message: Message| {
    let who = |actor: &ActorRef| {
      if Some(actor) == child.lock().unwrap().as_ref() {
        Who::Child
      } else if actor == &dead_letters {
        Who::DeadLetters
      } else {
        Who::Other(actor.path().to_string())
      }
    };
    let letter = if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      Letter {
        kind: letter.message().display_text(),
        suppressed: false,
        sender: who(letter.sender()),
        recipient: who(letter.recipient()),
      }
    } else if let Some(letter) = message.downcast_ref::<SuppressedDeadLetter>() {
      Letter {
        kind: letter.message().display_text(),
        suppressed: true,
        sender: who(letter.sender()),
        recipient: who(letter.recipient()),
      }
    } else {
      return;
    };
    sink.lock().unwrap().push(letter);
  });
  for class in [EventClass::of::<DeadLetter>(), EventClass::of::<SuppressedDeadLetter>()] {
    system.event_stream().subscribe(Some(collector.clone()), class);
  }
  log
}

#[derive(Debug, PartialEq, Eq)]
struct Difference {
  action: Action,
  model: Observation,
  actor_system: Observation,
}

fn first_difference(trace: &[Step]) -> Option<Difference> {
  let mut world = World::new();
  for step in trace {
    world.apply(step.action);
    let actual = world.observe();
    if actual != step.s.observed {
      return Some(Difference { action: step.action, model: step.s.observed.clone(), actor_system: actual });
    }
  }
  None
}

#[test]
fn closed_child_matches_quint() {
  assert_eq!(first_difference(&traces().closed_child_test), None);
}

#[test]
fn replay_rejects_each_mutant_at_its_send() {
  let traces = traces();
  let silent = Observation { notices: Vec::new(), letters: Vec::new(), stopped: true };
  assert_eq!(
    first_difference(&traces.dropped_closed_watch_test),
    Some(Difference {
      action: Action::WatchClosed,
      model: silent.clone(),
      actor_system: Observation { notices: vec![false], ..silent.clone() },
    })
  );
  let suppressed_terminate =
    Letter { kind: String::from("Terminate()"), suppressed: true, sender: Who::Child, recipient: Who::DeadLetters };
  assert_eq!(
    first_difference(&traces.dropped_resent_stop_test),
    Some(Difference {
      action: Action::StopClosed,
      model: silent.clone(),
      actor_system: Observation { letters: vec![suppressed_terminate], ..silent },
    })
  );
}
