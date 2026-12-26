// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `try_tell` of a typed system and of a typed reference on a running system.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::error::InvalidMessageException;
use fraktor_actor_typed::{actor_system::ActorSystem, behavior::Behaviors};
use fraktor_testkit_typed::behavior_test_kit::TestInbox;

// `try_tell` of the system and of its guardian delivers each
// given message once and in order, and a refused `None` delivers nothing.
#[test]
fn try_tell_delivers_given_messages_and_nothing_for_none() {
  let cases: [&[Option<&str>]; 5] =
    [&[None], &[Some("")], &[Some("a"), None, Some("b")], &[None, Some("a"), None], &[Some("a"), Some("a")]];
  for (index, messages) in cases.into_iter().enumerate() {
    for through_guardian in [false, true] {
      let inbox = TestInbox::<String>::named("try-tell");
      let reply_to = inbox.actor_ref().clone();
      let guardian = Behaviors::receive_message(move |message: String| {
        reply_to.tell(message);
        Behaviors::same()
      });
      let name = format!("try-tell-{index}-{through_guardian}");
      let sys = ActorSystem::new(guardian, &name, Arc::new(ChannelBoundary::new()));
      for message in messages {
        let given = message.map(String::from);
        let expected = if given.is_some() { Ok(()) } else { Err(InvalidMessageException::null_message()) };
        let result = if through_guardian { sys.guardian().try_tell(given) } else { sys.try_tell(given) };
        assert_eq!(result, expected, "{messages:?}, through the guardian: {through_guardian}");
      }
      sys.classic().downgrade().run_until_idle();
      let delivered: Vec<&str> = messages.iter().copied().flatten().collect();
      assert_eq!(inbox.receive_all(), delivered, "{messages:?}, through the guardian: {through_guardian}");
      let _termination = sys.terminate();
      sys.classic().downgrade().run_until_idle();
    }
  }
}
