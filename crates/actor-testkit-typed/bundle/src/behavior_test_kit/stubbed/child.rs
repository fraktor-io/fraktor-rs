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
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::UserValue;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ChildBehavior,
};

use crate::behavior_test_kit::{
  actor_system_stub::ActorSystemStub, any_inbox_ref::AnyInboxRef, message_queue::MessageQueue,
  starting_child::StartingChild, BehaviorTestKit,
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
  behavior: DropOneByOne<Option<ChildBehavior>>,
  actor_ref: ActorRef<Box<dyn Any + Send>>,
  started: Option<(UserValue<Box<dyn Any + Send>>, StartingChild)>,
  test_kit: Option<Box<dyn Any + Send>>,
}

impl StubbedChild {
  /// Creates the child at `path` with `uid`, starts `behavior` in it, and runs
  /// the tasks of `system`, as the constructor of `BehaviorTestKitImpl` does in
  /// Pekko's `StubbedActorContext.spawn`. The tasks that the parent has handed
  /// over in its turn run here too.
  ///
  /// # Panics
  ///
  /// Panics with the behavior's own panic when it fails to start, and with the
  /// panic of a task.
  pub(crate) fn new(behavior: ChildBehavior, path: ActorPath, uid: i32, system: Arc<ActorSystemStub>) -> Self {
    let behavior = UserValue::new(behavior);
    let queue = MessageQueue::default();
    let actor_ref = ActorRef::new(Arc::new(AnyInboxRef::new(path.clone(), uid, queue.clone())));
    let mut context = StartingChild::new(actor_ref.clone(), path, uid, queue, Arc::clone(&system));
    // The child starts on its own actor thread, as its own test kit's
    // constructor runs it in Pekko, so its setup may use its context's log;
    // the guard is released on a panic as well.
    let started = {
      let _guard = context.enter_actor_thread();
      behavior.start(&mut context).unwrap_or_else(|err| panic!("child behavior failed to start: {err}"))
    };
    let started = UserValue::new(started);
    system.run_all_tasks();
    let behavior = DropOneByOne(Some(behavior.into_inner()));
    Self { behavior, actor_ref, started: Some((started, context)), test_kit: None }
  }

  /// Creates the child of a message adapter at `path` with `uid`, which
  /// ignores every message, and runs the tasks of `system` as [`Self::new`]
  /// does (`StubbedActorContext.scala:175-189`).
  pub(crate) fn ignoring(path: ActorPath, uid: i32, system: Arc<ActorSystemStub>) -> Self {
    let queue = MessageQueue::default();
    let actor_ref = ActorRef::new(Arc::new(AnyInboxRef::new(path.clone(), uid, queue.clone())));
    let context = StartingChild::new(actor_ref.clone(), path, uid, queue, Arc::clone(&system));
    system.run_all_tasks();
    let started = UserValue::new(Box::new(()) as Box<dyn Any + Send>);
    Self { behavior: DropOneByOne(None), actor_ref, started: Some((started, context)), test_kit: None }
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
      let Some(behavior) = self.behavior.as_ref() else {
        let ignores = || UserValue::new(Behaviors::ignore::<U>());
        self.test_kit = Some(Box::new(context.into_test_kit(ignores(), ignores())));
        return self.typed_test_kit();
      };
      match (behavior.downcast::<U>(), started.into_inner().downcast::<Behavior<U>>()) {
        | (Some(initial), Ok(current)) => {
          self.test_kit = Some(Box::new(context.into_test_kit(UserValue::new(initial), UserValue::new(*current))));
        },
        | (_, started) => {
          // A read with another type puts the started state back, so the
          // child stays readable with its own type.
          let started = started.map_or_else(|started| started, |current| current as Box<dyn Any + Send>);
          self.started = Some((UserValue::new(started), context));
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
