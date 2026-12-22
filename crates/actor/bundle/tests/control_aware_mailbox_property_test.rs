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

use std::iter::repeat_n;
use std::mem;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{
  DispatchSettings, MailboxDefinition, MailboxKind, PushTimeout,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::{DeadLetter, DeadLetterLogLimit, DeadLetterSettings},
  Actor, ActorContext, Props,
};
use fraktor_actor_kernel::kernel::dispatch::message_queue::ControlMessage;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;

const CAPACITY: usize = 3;
const STEPS: usize = 256;
const SEEDS: [u64; 4] = [0x1547, 0xA11CE, 0xC0FFEE, 0x5EED];

struct Priority(usize);

impl ControlMessage for Priority {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Item {
  Normal(usize),
  Control(usize),
}

impl Item {
  fn from_message(message: &Message) -> Option<Self> {
    message
      .downcast_ref::<Priority>()
      .map(|priority| Self::Control(priority.0))
      .or_else(|| message.downcast_ref::<usize>().copied().map(Self::Normal))
  }

  fn send(self, recipient: &ActorRef, sender: &ActorRef) {
    match self {
      | Self::Normal(id) => recipient.tell(id, sender.clone()),
      | Self::Control(id) => recipient.tell(Priority(id), sender.clone()),
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Operation {
  Send(Item),
  Take,
}

#[derive(Debug, PartialEq, Eq)]
enum Effect {
  Delivered(Item),
  Rejected(Item),
}

#[derive(Debug, PartialEq, Eq)]
struct Departure {
  index: usize,
  operation: Operation,
  expected: Option<Effect>,
  observed: Vec<Effect>,
}

struct Recorder(Arc<Mutex<Vec<Effect>>>);

impl Actor for Recorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let item = Item::from_message(&message).expect("the actor receives numbered test messages");
    self.0.lock().unwrap().push(Effect::Delivered(item));
    Ok(())
  }
}

fn operations(mut seed: u64) -> impl Iterator<Item = Operation> {
  (0..STEPS)
    .map(move |id| {
      seed ^= seed << 13;
      seed ^= seed >> 7;
      seed ^= seed << 17;
      match seed % 5 {
        | 0 | 1 => Operation::Take,
        | 2 => Operation::Send(Item::Normal(id)),
        | _ => Operation::Send(Item::Control(id)),
      }
    })
    .chain(repeat_n(Operation::Take, STEPS + 1))
}

fn expect_effect(pending: &mut Vec<Item>, capacity: Option<usize>, operation: Operation) -> Option<Effect> {
  match operation {
    | Operation::Send(item) if capacity == Some(pending.len()) => Some(Effect::Rejected(item)),
    | Operation::Send(item) => {
      pending.push(item);
      None
    },
    | Operation::Take if pending.is_empty() => None,
    | Operation::Take => {
      let index = pending.iter().position(|item| matches!(item, Item::Control(_))).unwrap_or(0);
      Some(Effect::Delivered(pending.remove(index)))
    },
  }
}

fn system_with_mailbox(kind: MailboxKind) -> ActorSystem {
  let mut settings = DispatchSettings::new();
  settings
    .define_mailbox("under-test", MailboxDefinition::bounded(CAPACITY, 0).with_push_timeout(PushTimeout::ZERO))
    .set_mailbox_kind("under-test", kind);
  // A logging actor would compete with the mailbox for a manual run_one step.
  let setup =
    ActorSystemSetup::empty().with_setup(settings).and(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
  let system = ActorSystem::with_setup("ControlAwareMailboxProperty", Arc::new(ChannelBoundary::new()), setup);
  system.register_control_message::<Priority>();
  system
}

fn check_sequence(seed: u64, kind: MailboxKind, capacity: Option<usize>) -> Result<(), Departure> {
  let mut system = system_with_mailbox(kind);
  let effects = Arc::new(Mutex::new(Vec::new()));
  let refused = Arc::clone(&effects);
  let listener = system.function_ref("overflows", move |_sender, message| {
    if let Some(item) = message.downcast_ref::<DeadLetter>().and_then(|letter| Item::from_message(letter.message())) {
      refused.lock().unwrap().push(Effect::Rejected(item));
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());
  let delivered = Arc::clone(&effects);
  let actor = system.actor_of(Props::new(move || Recorder(Arc::clone(&delivered))).with_mailbox("under-test"));
  system.run_until_idle();
  let sender = system.dead_letters();

  let mut pending = Vec::new();
  for (index, operation) in operations(seed).enumerate() {
    let expected = expect_effect(&mut pending, capacity, operation);
    match operation {
      | Operation::Send(item) => item.send(&actor, &sender),
      | Operation::Take => {
        system.run_one();
      },
    }
    let observed = mem::take(&mut *effects.lock().unwrap());
    if observed != expected.as_slice() {
      return Err(Departure { index, operation, expected, observed });
    }
  }
  Ok(())
}

#[test]
fn numbered_messages_follow_control_priority_fifo_and_capacity() {
  for seed in SEEDS {
    for (kind, capacity) in
      [(MailboxKind::BoundedControlAware, Some(CAPACITY)), (MailboxKind::UnboundedControlAware, None)]
    {
      check_sequence(seed, kind, capacity).unwrap_or_else(|departure| {
        panic!("seed {seed:#x}, capacity {capacity:?}: {departure:?}");
      });
    }
  }
}

#[test]
fn rejects_a_mailbox_that_ignores_control_priority() {
  assert_eq!(
    check_sequence(SEEDS[0], MailboxKind::Bounded, Some(CAPACITY)),
    Err(Departure {
      index: 10,
      operation: Operation::Take,
      expected: Some(Effect::Delivered(Item::Control(8))),
      observed: vec![Effect::Delivered(Item::Normal(6))],
    }),
  );
}

#[test]
fn rejects_a_mailbox_that_ignores_capacity() {
  assert_eq!(
    check_sequence(SEEDS[0], MailboxKind::UnboundedControlAware, Some(CAPACITY)),
    Err(Departure {
      index: 12,
      operation: Operation::Send(Item::Control(12)),
      expected: Some(Effect::Rejected(Item::Control(12))),
      observed: vec![],
    }),
  );
}
