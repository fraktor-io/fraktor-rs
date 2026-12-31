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

//! The inbox of a behavior test kit.

use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_testkit_typed::behavior_test_kit::BehaviorTestKit;

use super::{
  super::{
    stage::{Call, Values},
    support::failure_of,
    value::Value,
  },
  unknown, Owner,
};

pub(super) struct Inbox(BehaviorTestKit<Value>);

impl Inbox {
  pub(super) fn open() -> Self {
    Self(BehaviorTestKit::new(Behaviors::empty()))
  }
}

impl Owner for Inbox {
  fn arrive(&mut self, value: Value) {
    self.0.self_inbox().actor_ref().tell(value);
  }

  fn receive(&mut self, _count: usize) -> Vec<Value> {
    self.0.self_inbox().receive_all()
  }

  fn fail(&mut self, call: Call, waiting: usize, values: &mut Values) -> bool {
    let inbox = self.0.self_inbox();
    match call {
      | Call::ExpectOther => {
        let failure = failure_of(|| {
          inbox.expect_message(values.next());
        });
        failure.starts_with(if waiting == 0 { "expected message: Value" } else { "expected: Value" })
      },
      | Call::ReceiveOtherType => {
        inbox.actor_ref().unsafe_upcast::<Box<Value>>().tell(Box::new(values.next()));
        failure_of(|| drop(inbox.receive_all())).ends_with("holds a message of another type")
      },
      | other => unknown(other),
    }
  }

  fn close_before_its_system(self: Box<Self>) {
    drop(self);
  }
}

/// A walk may end with a full inbox, whose own queue is not part of the model (#3948).
impl Drop for Inbox {
  fn drop(&mut self) {
    self.0.self_inbox().receive_all().iter().for_each(Value::disarm);
  }
}
