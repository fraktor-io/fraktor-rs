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

//! A child spawned in a stubbed actor context.

use std::{
  any::{type_name, Any},
  sync::Arc,
};

use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ChildBehavior,
};

use crate::behavior_test_kit::{
  actor_system_stub::ActorSystemStub, any_inbox_ref::AnyInboxRef, behavior_test_kit_value::BehaviorTestKit,
  message_queue::MessageQueue, starting_child::StartingChild,
};

/// A child of a stubbed actor context.
///
/// Mirrors the `BehaviorTestKitImpl` that Pekko's `StubbedActorContext` keeps
/// for each child. The child's behavior starts when the child is spawned
/// ([`Self::start`]). The context does not know the child's message type then,
/// so it keeps what the child did while it started with the type erased, and
/// makes the child's test kit when the test first reads the child with its
/// type (docs/design/issue-1361-stubbed-child-start.md).
///
/// The child of a message adapter runs `ignore` with the adapter's input
/// type (`StubbedActorContext.scala:175-189`), which the context does not
/// know either; it has no behavior here, and its test kit runs `ignore` with
/// the type the test first reads it with.
pub(crate) struct StubbedChild {
  behavior: Option<ChildBehavior>,
  actor_ref: ActorRef<Box<dyn Any + Send>>,
  started: Option<(Box<dyn Any + Send>, StartingChild)>,
  test_kit: Option<Box<dyn Any + Send>>,
}

impl StubbedChild {
  /// Creates the child at `path` with `uid` and starts `behavior` in it.
  ///
  /// # Panics
  ///
  /// Panics with the behavior's own panic when it fails to start, as the
  /// constructor of `BehaviorTestKitImpl` throws in Pekko's
  /// `StubbedActorContext.spawn`.
  pub(crate) fn new(behavior: ChildBehavior, path: ActorPath, uid: i32, system: Arc<ActorSystemStub>) -> Self {
    let queue = MessageQueue::default();
    let actor_ref = ActorRef::new(Arc::new(AnyInboxRef::new(path.clone(), uid, queue.clone())));
    let mut context = StartingChild::new(actor_ref.clone(), path, uid, queue, system);
    // The child starts on its own actor thread, as its own test kit's
    // constructor runs it in Pekko, so its setup may use its context's log;
    // the guard is released on a panic as well.
    let started = {
      let _guard = context.enter_actor_thread();
      behavior.start(&mut context).unwrap_or_else(|err| panic!("child behavior failed to start: {err}"))
    };
    Self { behavior: Some(behavior), actor_ref, started: Some((started, context)), test_kit: None }
  }

  /// Creates the child of a message adapter at `path` with `uid`, which
  /// ignores every message.
  pub(crate) fn ignoring(path: ActorPath, uid: i32, system: Arc<ActorSystemStub>) -> Self {
    let queue = MessageQueue::default();
    let actor_ref = ActorRef::new(Arc::new(AnyInboxRef::new(path.clone(), uid, queue.clone())));
    let context = StartingChild::new(actor_ref.clone(), path, uid, queue, system);
    Self { behavior: None, actor_ref, started: Some((Box::new(()), context)), test_kit: None }
  }

  /// Returns the reference of the child.
  pub(crate) fn actor_ref(&self) -> &ActorRef<Box<dyn Any + Send>> {
    &self.actor_ref
  }

  /// Returns the test kit of the child, made on the first call from what the
  /// child did while it started.
  ///
  /// # Panics
  ///
  /// Panics when the messages of the child are not of type `U`.
  pub(crate) fn test_kit<U: Send + 'static>(&mut self) -> &mut BehaviorTestKit<U> {
    if let Some((started, context)) = self.started.take() {
      let Some(behavior) = &self.behavior else {
        self.test_kit = Some(Box::new(context.into_test_kit(Behaviors::ignore::<U>(), Behaviors::ignore::<U>())));
        return self.typed_test_kit();
      };
      match (behavior.downcast::<U>(), started.downcast::<Behavior<U>>()) {
        | (Some(initial), Ok(current)) => {
          self.test_kit = Some(Box::new(context.into_test_kit(initial, *current)));
        },
        | (_, started) => {
          // A read with another type puts the started state back, so the
          // child stays readable with its own type.
          let started = started.map_or_else(|started| started, |current| current as Box<dyn Any + Send>);
          self.started = Some((started, context));
          panic!("{:?} does not take messages of {}", self.actor_ref, type_name::<U>());
        },
      }
    }
    self.typed_test_kit()
  }

  fn typed_test_kit<U: Send + 'static>(&mut self) -> &mut BehaviorTestKit<U> {
    match self.test_kit.as_mut().and_then(|test_kit| test_kit.downcast_mut::<BehaviorTestKit<U>>()) {
      | Some(test_kit) => test_kit,
      | None => panic!("{:?} does not take messages of {}", self.actor_ref, type_name::<U>()),
    }
  }
}
