// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `StashStateSpec.scala:29-84`.

use alloc::sync::Arc;
use core::time::Duration;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

use crate::internal::{Input, SharedStash};

enum InternalProtocol {
  RecoveryPermitGranted,
  IncomingCommand,
}

/// `StashStateSpec.scala:49-70`. Unlike the original, it also reports the size after the stash was cleared.
fn test_behavior(probe: ActorRef<u64>) -> Behavior<InternalProtocol> {
  Behaviors::setup(move |_| {
    let stash = Arc::new(SharedStash::new(42));
    let (stopping, sizes, cleared_sizes) = (Arc::clone(&stash), probe.clone(), probe.clone());
    Behaviors::receive_with_signal(
      move |_, message| match message {
        | InternalProtocol::RecoveryPermitGranted => {
          assert!(stash.stash(Input::Command(message)).is_ok(), "the stash is full");
          sizes.tell(stash.usage().0);
          Behaviors::same()
        },
        | InternalProtocol::IncomingCommand => Behaviors::stopped(),
      },
      move |_, _| {
        stopping.clear();
        cleared_sizes.tell(stopping.usage().0);
        Behaviors::stopped()
      },
    )
  })
}

/// `StashStateSpec.scala:33-46`. Each actor makes a stash of its own, so the original passes even when
/// nothing is cleared. The size after `PostStop` shows it.
#[test]
fn clear_buffer_on_post_stop() {
  let kit = ActorTestKit::new("StashStateSpec");
  let probe = kit.create_test_probe();
  let behavior = test_behavior(probe.actor_ref().clone());
  let actor = kit.spawn(behavior.clone());
  actor.tell(InternalProtocol::RecoveryPermitGranted);
  actor.tell(InternalProtocol::RecoveryPermitGranted);
  probe.expect_message(1);
  probe.expect_message(2);
  actor.tell(InternalProtocol::IncomingCommand);
  probe.expect_message(0);
  probe.expect_terminated_within(&actor, Duration::from_millis(100));

  kit.spawn(behavior).tell(InternalProtocol::RecoveryPermitGranted);
  probe.expect_message(1);
}
