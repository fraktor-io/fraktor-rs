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

//! The inbox for the reply to a question.

use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behaviors};
use fraktor_testkit_typed::behavior_test_kit::{BehaviorTestKit, ReplyInbox};

use super::{
  super::{
    stage::{Call, Values},
    support::failure_of,
    value::Value,
  },
  unknown, Owner,
};

/// A question, with the reply that it gets.
type Question = (ActorRef<Value>, Option<Value>);

pub(super) struct Reply {
  kit: BehaviorTestKit<Question>,
  inbox: ReplyInbox<Value>,
}

impl Reply {
  pub(super) fn open() -> Self {
    let mut kit = BehaviorTestKit::new(Behaviors::receive_message(|(reply_to, reply): Question| {
      if let Some(reply) = reply {
        reply_to.tell(reply);
      }
      Behaviors::same()
    }));
    let inbox = kit.run_ask(|reply_to| (reply_to, None));
    Self { kit, inbox }
  }
}

impl Owner for Reply {
  fn arrive(&mut self, value: Value) {
    self.inbox = self.kit.run_ask(|reply_to| (reply_to, Some(value)));
  }

  fn receive(&mut self, _count: usize) -> Vec<Value> {
    vec![self.inbox.receive_reply()]
  }

  fn fail(&mut self, call: Call, waiting: usize, values: &mut Values) -> bool {
    let inbox = &mut self.inbox;
    match call {
      | Call::ExpectOther => {
        let failure = failure_of(|| inbox.expect_reply(values.next()));
        if waiting == 0 {
          failure.starts_with("polling on an empty inbox") || failure == "Reply was already received"
        } else {
          failure.starts_with("Expected Value")
        }
      },
      | Call::ExpectNothing => failure_of(|| {
        inbox.expect_no_reply();
      })
      .starts_with("Expected no reply, but Value"),
      | other => unknown(other),
    }
  }

  fn close_before_its_system(self: Box<Self>) {
    drop(self);
  }
}

/// A walk may end with a reply, whose queue is not part of the model (#3948).
impl Drop for Reply {
  fn drop(&mut self) {
    if self.inbox.has_reply() {
      self.inbox.receive_reply().disarm();
    }
  }
}
