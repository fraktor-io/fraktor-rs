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

//! The actor that collects the messages a test expects.

use core::mem;
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::message::Message;

use crate::test_kit::actor_queue::TestActorQueue;
use crate::test_kit::set_auto_pilot::SetAutoPilot;
use crate::test_kit::set_ignore::SetIgnore;
use crate::test_kit::un_watch::UnWatch;
use crate::test_kit::watch::Watch;
use crate::test_kit::AutoPilot;
use crate::test_kit::AutoPilotControl;

#[cfg(test)]
#[path = "actor_test.rs"]
mod tests;

/// The filter that decides which messages the test actor drops.
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
pub(crate) type Ignore = Box<dyn Fn(&Message) -> bool + Send>;

/// Forwards every message it receives to the queue of the test kit.
///
/// Mirrors `org.apache.pekko.testkit.TestActor`: an actor with a mailbox that
/// `TestKitBase` starts below `/system`. The mailbox handles `PoisonPill`,
/// `Kill`, and `Identify` before they reach the actor, as
/// `ActorCell.autoReceiveMessage` does, and a `Kill` fails the actor, so the
/// system guardian logs the failure and stops it.
///
/// For each message it runs the installed auto pilot first, then consults the
/// ignore filter, and queues the message only when the filter does not drop
/// it. That order matters: a pilot sees every message, while an ignored
/// message never reaches `expectMsg`. The filter and the pilot change through
/// [`SetIgnore`] and [`SetAutoPilot`], so a change applies from its place in
/// the mailbox on. Both belong to one incarnation, as the fields of Pekko's
/// `TestActor` do, so a restart clears them; the queue outlives the restart.
/// [`Watch`] and [`UnWatch`] start and end a watch from their place in the
/// mailbox on. Neither the pilot nor the filter sees any of these four
/// messages, and none of them is queued.
pub(crate) struct TestActor {
  queue: Arc<TestActorQueue>,
  /// This and the pilot are values of the user. The actor drops each by
  /// itself, as each drop may panic.
  ignore: DropOneByOne<Option<Ignore>>,
  pilot: DropOneByOne<Option<Box<dyn AutoPilot>>>,
}

impl TestActor {
  /// Returns the recipe of a test actor that queues into `queue`.
  ///
  /// Mirrors `TestActor.props(queue)`.
  pub(crate) fn props(queue: Arc<TestActorQueue>) -> Props {
    Props::new(move || TestActor { queue: Arc::clone(&queue), ignore: DropOneByOne(None), pilot: DropOneByOne(None) })
  }

  /// Runs the pilot on `message` and keeps it unless it asks to be removed.
  fn pilot(&mut self, context: &ActorContext<'_>, message: &Message) {
    let mut kept = mem::take(&mut self.pilot);
    let Some(pilot) = kept.as_mut() else {
      return;
    };
    if pilot.run(&context.sender(), message.clone()) == AutoPilotControl::KeepRunning {
      self.pilot = kept;
    }
  }
}

impl Actor for TestActor {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.queue.mark_started();
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(set) = message.downcast_ref::<SetIgnore>() {
      self.ignore = DropOneByOne(set.take());
      return Ok(());
    }
    if let Some(watch) = message.downcast_ref::<Watch>() {
      context.watch(watch.target())?;
      return Ok(());
    }
    if let Some(unwatch) = message.downcast_ref::<UnWatch>() {
      context.unwatch(unwatch.target());
      return Ok(());
    }
    if let Some(set) = message.downcast_ref::<SetAutoPilot>() {
      self.pilot = DropOneByOne(set.take());
      return Ok(());
    }
    self.pilot(context, &message);
    let ignored = self.ignore.as_ref().is_some_and(|filter| filter(&message));
    if !ignored {
      self.queue.push(context.sender(), message);
    }
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.queue.post_stop(&context.self_ref(), context.system().dead_letters());
    Ok(())
  }

  /// Places the children a test starts under a stopping strategy.
  ///
  /// Pekko's `TestActor` delegates to the strategy `TestKit` registers for each
  /// child, which is `OneForOneStrategy` with a stop directive unless the
  /// child was started with its own strategy.
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::stopping_strategy()
  }
}
