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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/java-jdk21-only/org/apache/pekko/actor/UntypedStashJavaAPI.java
//   actor-tests/src/test/java-jdk21-only/org/apache/pekko/actor/StashJavaAPITestUntypedActors.java
//
// All three cases of the original are ported.
//
// - `UntypedAbstractActorWithStash`, `UntypedAbstractActorWithUnboundedStash`
//   and `UntypedAbstractActorWithUnrestrictedStash` differ only in the message queue
//   they require (`RequiresMessageQueue`). The port declares the same
//   requirement with `Actor::mailbox_requirement`: a deque for `WithStash`,
//   an unbounded deque for `WithUnboundedStash`, and none for
//   `WithUnrestrictedStash`, which the original gives
//   `pekko.actor.mailbox.unbounded-deque-based` with `withMailbox`.
// - The original's `testReceive` helper is `test_receive`, and `StashSupport`
//   is the actor's `ActorContext`.
// - The original's system takes `ActorWithBoundedStashSpec.testConf`, whose
//   dispatcher and mailbox entries none of these recipes name, so the port
//   starts the system without them.

use fraktor_actor_kernel::kernel::{
  actor::{
    dispatch_settings::{MailboxRequirement, MailboxSemantics},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

/// `StashJavaAPITestUntypedActors.testReceive`.
fn test_receive(message: &Message, count: i32, context: &mut ActorContext<'_>) -> Result<i32, ActorError> {
  if let Some(s) = message.downcast_ref::<&'static str>() {
    if count < 0 {
      context.sender().tell(s.len() as i32, context.self_ref());
    } else if count == 2 {
      context.unstash_all();
      return Ok(-1);
    } else {
      context.stash()?;
      return Ok(count + 1);
    }
  } else if let Some(value) = message.downcast_ref::<i32>() {
    assert_eq!(5, *value);
  }
  Ok(count)
}

/// `StashJavaAPITestUntypedActors.WithStash`.
struct WithStash {
  count: i32,
}

impl Actor for WithStash {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::Deque)
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.count = test_receive(&message, self.count, context)?;
    Ok(())
  }
}

/// `StashJavaAPITestUntypedActors.WithUnboundedStash`.
struct WithUnboundedStash {
  count: i32,
}

impl Actor for WithUnboundedStash {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::Semantics(MailboxSemantics::UnboundedDeque))
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.count = test_receive(&message, self.count, context)?;
    Ok(())
  }
}

/// `StashJavaAPITestUntypedActors.WithUnrestrictedStash`.
struct WithUnrestrictedStash {
  count: i32,
}

impl Actor for WithUnrestrictedStash {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.count = test_receive(&message, self.count, context)?;
    Ok(())
  }
}

/// `testAStashApi`.
fn test_a_stash_api(props: Props) {
  let mut spec = FraktorSpec::new("UntypedStashJavaAPI");
  let actor = spec.system_mut().actor_of(props);
  let mut probe = TestProbe::new(spec.system_mut());
  probe.send(&actor, "Hello");
  probe.send(&actor, "Hello2");
  probe.send(&actor, "Hello12");
  spec.system_mut().run_until_idle();
  assert_eq!(probe.expect_msg_type::<i32>(), 5);
  spec.terminate();
}

// "mustBeAbleToUseStash"
#[test]
fn must_be_able_to_use_stash() {
  test_a_stash_api(Props::new(|| WithStash { count: 0 }));
}

// "mustBeAbleToUseUnboundedStash"
#[test]
fn must_be_able_to_use_unbounded_stash() {
  test_a_stash_api(Props::new(|| WithUnboundedStash { count: 0 }));
}

// "mustBeAbleToUseUnrestrictedStash"
#[test]
fn must_be_able_to_use_unrestricted_stash() {
  test_a_stash_api(
    Props::new(|| WithUnrestrictedStash { count: 0 }).with_mailbox("pekko.actor.mailbox.unbounded-deque-based"),
  );
}
