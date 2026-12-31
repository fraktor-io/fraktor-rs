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

//! A logging test kit, and the system whose events it counts.

use std::{mem, time::Duration};

use fraktor_actor_kernel::kernel::actor::logging::Info;
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  logging_test_kit::{LoggingEvent, LoggingTestKit},
  TestKitSettings,
};

use super::{
  super::{
    stage::{Call, Slot, Values},
    support::failure_of,
    value::Value,
  },
  unknown, Owner,
};

pub(super) struct Logging {
  expected: LoggingTestKit,
  kit: ActorTestKit,
}

impl Logging {
  pub(super) fn open() -> Self {
    Self { expected: LoggingTestKit::info("event"), kit: ActorTestKit::new("TestKitQueueDropMbt") }
  }
}

impl Owner for Logging {
  fn install(&mut self, slot: Slot, value: Value) {
    assert!(matches!(slot, Slot::Custom), "no {slot:?} is kept here");
    let test = move |_: &LoggingEvent| {
      value.look();
      true
    };
    self.expected = mem::replace(&mut self.expected, LoggingTestKit::empty()).with_custom(test);
  }

  fn fail(&mut self, call: Call, _waiting: usize, values: &mut Values) -> bool {
    let Self { expected, kit } = self;
    match call {
      | Call::ExpectTooFewEvents => {
        let quick = TestKitSettings::new().with_filter_leeway(Duration::ZERO);
        failure_of(|| drop(expected.expect_with_settings(kit.system(), quick, || values.next())))
          .starts_with("Timeout (0ns) waiting for 1 messages on LoggingTestKit")
      },
      | Call::ExpectTooManyEvents => failure_of(|| {
        drop(expected.expect(kit.system(), || {
          let stream = kit.system().classic().event_stream();
          (0..2).for_each(|_| stream.publish(Info::new("src".to_owned(), 0, "event")));
          values.next()
        }));
      })
      .starts_with("Received 1 excess messages on LoggingTestKit"),
      | other => unknown(other),
    }
  }

  fn close_before_its_system(self: Box<Self>) {
    let Self { expected, mut kit } = *self;
    drop(expected);
    kit.shutdown_test_kit();
  }

  fn close_after_its_system(self: Box<Self>) {
    let Self { expected, mut kit } = *self;
    kit.shutdown_test_kit();
    drop(kit);
    drop(expected);
  }
}
