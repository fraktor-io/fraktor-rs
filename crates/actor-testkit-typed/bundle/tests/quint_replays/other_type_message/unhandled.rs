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

//! A behavior of a synchronous test that leaves messages of two types unhandled.

use std::io;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, PartialReceive},
  context::ActorContext,
};
use fraktor_testkit_typed::behavior_test_kit::{BehaviorTestKit, TestInbox};
use serde::{Deserialize, Serialize};

use super::stand::{Foreign, Letter, Origin};
use crate::test_kit_queue_drop::{Notes, Value};

/// Whose context the unhandled messages are in. The names are those of the model.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
pub(super) enum Owner {
  Kit,
  Child,
}

/// A message of the behavior. It leaves the first one unhandled, and its inner behavior the value of the other.
enum Order {
  Leave(Value),
  LeaveInner(Value),
}

impl Order {
  fn new(notes: &Notes, letter: Letter) -> Self {
    let value = notes.value(letter.id);
    match letter.origin {
      | Origin::Own => Self::Leave(value),
      | Origin::Other => Self::LeaveInner(value),
    }
  }
}

fn leave<T: Send + 'static>(context: &mut dyn ActorContext<T>, message: T) {
  drop(context.delegate(Behaviors::receive_partial(|_, message| PartialReceive::Unhandled(message)), message));
}

fn obey(context: &mut dyn ActorContext<Order>, order: Order) {
  if matches!(order, Order::Leave(_)) {
    return leave(context, order);
  }
  let inner = Behaviors::receive(|context: &mut dyn ActorContext<Foreign>, message| {
    leave(context, message);
    Behaviors::same()
  });
  let transformed = inner.transform_messages(|order: Order| match order {
    | Order::LeaveInner(value) => Some(Foreign(value)),
    | Order::Leave(_) => None,
  });
  drop(context.delegate(transformed, order));
}

fn obedient() -> Behavior<Order> {
  Behaviors::receive(|context: &mut dyn ActorContext<Order>, order| {
    obey(context, order);
    Behaviors::same()
  })
}

/// A child that leaves `letters` unhandled as it starts, in the kit of its parent.
fn parent_of(notes: Notes, letters: Vec<Letter>) -> (BehaviorTestKit<()>, ActorRef<Order>) {
  let spawned = TestInbox::<ActorRef<Order>>::new();
  let told = spawned.actor_ref().clone();
  let kit = BehaviorTestKit::new(Behaviors::setup(move |context: &mut dyn ActorContext<()>| {
    let (notes, letters) = (notes.clone(), letters.clone());
    let child = Behaviors::setup(move |context: &mut dyn ActorContext<Order>| {
      letters.iter().for_each(|letter| obey(context, Order::new(&notes, *letter)));
      obedient()
    });
    told.tell(context.spawn(child, "child"));
    Behaviors::empty()
  }));
  (kit, spawned.receive_message())
}

/// The kit of the behavior.
enum Stage {
  Own(BehaviorTestKit<Order>),
  /// A child that has not started. It leaves these letters unhandled as it starts, before the kit knows the
  /// type of its messages.
  Waiting(Vec<Letter>),
  Child(BehaviorTestKit<()>, ActorRef<Order>),
}

/// The unhandled messages of a behavior, in the context of its own kit or of a child.
pub(super) struct Unhandled {
  stage: Stage,
  notes: Notes,
}

impl Unhandled {
  pub(super) fn of(owner: Owner, notes: Notes) -> Self {
    let stage = match owner {
      | Owner::Kit => Stage::Own(BehaviorTestKit::new(obedient())),
      | Owner::Child => Stage::Waiting(Vec::new()),
    };
    Self { stage, notes }
  }

  /// Lets the behavior leave `letter` unhandled.
  pub(super) fn leave(&mut self, letter: Letter) {
    if let Stage::Waiting(letters) = &mut self.stage {
      return letters.push(letter);
    }
    let order = Order::new(&self.notes, letter);
    self.kit().run(order);
  }

  /// The kit of the behavior. The first call for a child starts it and reads it.
  fn kit(&mut self) -> &mut BehaviorTestKit<Order> {
    if let Stage::Waiting(letters) = &self.stage {
      let (kit, child) = parent_of(self.notes.clone(), letters.clone());
      self.stage = Stage::Child(kit, child);
    }
    match &mut self.stage {
      | Stage::Own(kit) => kit,
      | Stage::Child(kit, child) => kit.child_test_kit(child),
      | Stage::Waiting(_) => panic!("the child has started"),
    }
  }

  /// The numbers of the unhandled messages, in the order in which the test sees them.
  pub(super) fn read(&mut self) -> io::Result<Vec<usize>> {
    let context = self.kit().context();
    let (mut all, mut own) = (Vec::new(), Vec::new());
    for message in context.unhandled_messages_any() {
      if let Some(Foreign(value)) = message.downcast_ref() {
        all.push(value.id());
      } else if let Some(Order::Leave(value)) = message.downcast_ref() {
        all.push(value.id());
        own.push(value.id());
      } else {
        return Err(io::Error::other("the test sees a message of no known type"));
      }
    }
    let typed = context.unhandled_messages().iter().map(|order| match order {
      | Order::Leave(value) | Order::LeaveInner(value) => value.id(),
    });
    if !typed.eq(own.iter().copied()) {
      return Err(io::Error::other(format!("`unhandled_messages` differs from the own messages {own:?}")));
    }
    Ok(all)
  }

  pub(super) fn clear(&mut self) {
    self.kit().context_mut().clear_unhandled();
  }
}
