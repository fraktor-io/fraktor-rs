// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A child behavior whose message type is erased.

use alloc::{boxed::Box, sync::Arc};
use core::{
  any::{type_name, Any, TypeId},
  fmt,
};

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef as ClassicActorRef, supervision::ActorError, Props as ClassicProps,
};

use crate::{
  behavior::Behavior,
  internal::{
    actor_ref::ErasedMessage,
    adapter::{actor::ActorAdapter, carried::CarriedMessage},
    context::erased::{ErasedActorContext, ErasedContextView},
  },
  props::Props as TypedProps,
};

/// The behavior of a child to spawn, with its message type erased.
///
/// [`ActorContext::spawn_child`](crate::context::ActorContext::spawn_child)
/// takes the child behavior in this form, so that the context stays object
/// safe. Pekko passes a `Behavior[U]` to `spawn` and erases `U` on the JVM; a
/// context that runs the child takes the typed behavior back with
/// [`Self::downcast`].
///
/// Two child behaviors are equal when they are the same behavior, as Pekko
/// compares behaviors by reference (`Effect.Spawned.equals`).
///
/// Only [`Self::new`] knows the child's message type, so it also keeps how
/// a context that runs the child in a system creates the child's actor and
/// sends it a message of the erased type.
pub struct ChildBehavior {
  behavior: Arc<dyn ErasedBehavior>,
  same_instance: fn(&dyn Any, &dyn Any) -> bool,
  describe: fn(&dyn Any, &mut fmt::Formatter<'_>) -> fmt::Result,
  tell_classic: fn(ErasedMessage, &ClassicActorRef),
}

/// A behavior whose message type is erased, which still starts in a context
/// and makes the kernel recipe of the actor that runs it.
trait ErasedBehavior: Send + Sync {
  fn as_any(&self) -> &dyn Any;

  fn start(&self, context: &mut dyn ErasedActorContext) -> Result<Box<dyn Any + Send>, ActorError>;

  fn classic_props(&self, props: &TypedProps) -> ClassicProps;
}

impl<U: Send + 'static> ErasedBehavior for Behavior<U> {
  fn as_any(&self) -> &dyn Any {
    self
  }

  fn start(&self, context: &mut dyn ErasedActorContext) -> Result<Box<dyn Any + Send>, ActorError> {
    let mut view = ErasedContextView::<U>::new(context);
    Ok(Box::new(self.clone().start(&mut view)?.validate_as_initial()))
  }

  fn classic_props(&self, props: &TypedProps) -> ClassicProps {
    ActorAdapter::props_with(self.clone(), props)
  }
}

impl ChildBehavior {
  /// Erases the message type of `behavior`.
  pub fn new<U: Send + 'static>(behavior: Behavior<U>) -> Self {
    Self {
      behavior: Arc::new(behavior),
      same_instance: same_instance::<U>,
      describe: describe::<U>,
      tell_classic: tell_classic::<U>,
    }
  }

  /// Returns the behavior, when its messages are of type `U`.
  pub fn downcast<U: 'static>(&self) -> Option<Behavior<U>> {
    self.behavior.as_any().downcast_ref::<Behavior<U>>().cloned()
  }

  /// Starts the behavior in `context`, as an actor that runs it starts it,
  /// and returns the started `Behavior<U>` boxed.
  ///
  /// Mirrors the start in the constructor of `BehaviorTestKitImpl`
  /// (`Behavior.validateAsInitial(Behavior.start(initialBehavior, context))`),
  /// which Pekko's `StubbedActorContext.spawn` makes for each child.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when starting the child behavior fails.
  ///
  /// # Panics
  ///
  /// Panics with the behavior's own panic when it fails to start, and when
  /// the started behavior is `same` or `unhandled`.
  pub fn start(&self, context: &mut dyn ErasedActorContext) -> Result<Box<dyn Any + Send>, ActorError> {
    self.behavior.start(context)
  }

  /// Returns the kernel recipe of the actor that runs this behavior with
  /// `props`.
  pub(crate) fn classic_props(&self, props: &TypedProps) -> ClassicProps {
    self.behavior.classic_props(props)
  }

  /// Returns how to send a message of the erased type to the actor that
  /// runs this behavior.
  pub(crate) fn tell_classic(&self) -> fn(ErasedMessage, &ClassicActorRef) {
    self.tell_classic
  }
}

/// Sends `message` to the child's actor.
///
/// # Panics
///
/// Panics when `message` is not of the child's message type `U`: the
/// reference [`ActorContext::spawn_child`](crate::context::ActorContext::spawn_child)
/// returns takes any message, and a caller that restores the child's type
/// sends only messages of that type.
fn tell_classic<U: Send + 'static>(message: ErasedMessage, target: &ClassicActorRef) {
  if TypeId::of::<U>() == TypeId::of::<Box<dyn Any + Send>>() {
    message.deliver(target);
    return;
  }
  let (message, event) = message.into_parts();
  match message.downcast::<U>() {
    | Ok(message) => {
      target.tell(CarriedMessage::new(*message).into_message().made_from(event), target.no_sender());
    },
    | Err(_) => panic!("a child whose messages are of type {} was sent a message of another type", type_name::<U>()),
  }
}

fn same_instance<U: 'static>(left: &dyn Any, right: &dyn Any) -> bool {
  match (left.downcast_ref::<Behavior<U>>(), right.downcast_ref::<Behavior<U>>()) {
    | (Some(left), Some(right)) => left.is_instance(right),
    | _ => false,
  }
}

fn describe<U: 'static>(behavior: &dyn Any, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
  match behavior.downcast_ref::<Behavior<U>>() {
    | Some(behavior) => fmt::Debug::fmt(behavior, formatter),
    | None => formatter.write_str("ChildBehavior"),
  }
}

impl Clone for ChildBehavior {
  fn clone(&self) -> Self {
    Self {
      behavior: self.behavior.clone(),
      same_instance: self.same_instance,
      describe: self.describe,
      tell_classic: self.tell_classic,
    }
  }
}

impl PartialEq for ChildBehavior {
  fn eq(&self, other: &Self) -> bool {
    (self.same_instance)(self.behavior.as_any(), other.behavior.as_any())
  }
}

impl Eq for ChildBehavior {}

impl fmt::Debug for ChildBehavior {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    (self.describe)(self.behavior.as_any(), formatter)
  }
}
