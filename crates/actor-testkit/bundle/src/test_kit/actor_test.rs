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

//! Unit tests for the test actor.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::message::Message;

use super::TestActor;
use crate::test_kit::set_ignore::SetIgnore;
use crate::test_kit::TestActorQueue;

mod test_actor_ignore_mbt_test;

/// Starts a test actor below `/system` that queues into the returned queue.
use core::iter;
fn spawn(system: &ActorSystem, name: &str) -> (ActorRef, Arc<TestActorQueue>) {
  let queue = Arc::new(TestActorQueue::new());
  let actor =
    system.downgrade().system_actor_of(TestActor::props(Arc::clone(&queue)), name).expect("the test actor starts");
  (actor, queue)
}

#[test]
fn a_filter_that_installs_another_filter_on_the_same_test_actor_applies_it_from_its_place_in_the_mailbox() {
  let mut system = ActorSystem::new("TestActorTest", Arc::new(ChannelBoundary::new()));
  let (actor, queue) = spawn(&system, "reentrant");
  let same_actor = actor.clone();
  let dead_letters = system.dead_letters();
  actor.tell(
    SetIgnore::new(Box::new(move |message: &Message| {
      if *message == "judged by the first filter" {
        same_actor.tell(SetIgnore::new(Box::new(|_| true)), dead_letters.clone());
      }
      false
    })),
    system.dead_letters(),
  );
  actor.tell("judged by the first filter", system.dead_letters());
  actor.tell("judged by the first filter too", system.dead_letters());
  system.run_until_idle();
  actor.tell("judged by the second filter", system.dead_letters());
  system.run_until_idle();

  let kept: Vec<_> =
    iter::from_fn(|| queue.take_next().into_inner()).map(|received| received.message().clone()).collect();
  assert_eq!(kept.len(), 2, "kept {kept:?}");
  assert!(kept[0] == "judged by the first filter" && kept[1] == "judged by the first filter too", "kept {kept:?}");
}
