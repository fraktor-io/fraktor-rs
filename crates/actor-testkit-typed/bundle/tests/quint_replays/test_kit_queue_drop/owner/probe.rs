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

//! A typed test probe.

use std::time::Duration;

use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, FishingOutcome};

use super::{
  super::{
    stage::{Call, Values},
    support::failure_of,
    value::Value,
  },
  exceed_the_limit, is_too_quick, is_too_slow, too_long, unknown, Owner, LIMIT,
};

const REFUSAL: &str = "no such message";

pub(super) struct Probe {
  kit: ActorTestKit,
  probe: TestProbe<Value>,
}

impl Probe {
  pub(super) fn open() -> Self {
    let kit = ActorTestKit::new("TestKitQueueDropMbt");
    let probe = kit.create_test_probe();
    Self { kit, probe }
  }

  /// Fishes for the messages, and lets `last` answer the last one.
  fn fish(&self, waiting: usize, last: impl Fn() -> FishingOutcome) -> String {
    let mut seen = 0;
    failure_of(|| {
      drop(self.probe.fish_for_message(Duration::ZERO, "", |_| {
        seen += 1;
        if seen < waiting {
          FishingOutcome::Continue
        } else {
          last()
        }
      }));
    })
  }
}

impl Owner for Probe {
  fn arrive(&mut self, value: Value) {
    self.probe.actor_ref().tell(value);
    self.kit.system().classic().downgrade().run_until_idle();
  }

  fn receive(&mut self, count: usize) -> Vec<Value> {
    self.probe.receive_messages_within(count, Duration::ZERO)
  }

  fn fail(&mut self, call: Call, waiting: usize, values: &mut Values) -> bool {
    let Self { probe, .. } = self;
    match call {
      | Call::ExpectNothing => {
        failure_of(|| probe.expect_no_message_within(Duration::ZERO)).starts_with("Received unexpected message Value")
      },
      | Call::ExpectOther => {
        let failure = failure_of(|| drop(probe.expect_message_within(Duration::ZERO, values.next())));
        let expected = if waiting == 0 { "timeout (0ns) during expectMessage" } else { "expected Value" };
        failure.starts_with(expected)
      },
      | Call::ReceiveTooMany => {
        let wanted = waiting + 1;
        let failure = failure_of(|| drop(probe.receive_messages_within(wanted, Duration::ZERO)));
        failure == format!("timeout (0ns) while expecting {wanted} messages (got {waiting})")
      },
      | Call::FishInVain => {
        self.fish(waiting, || FishingOutcome::Continue).starts_with("timeout (0ns) during fishForMessage")
      },
      | Call::FishIgnoresAll => failure_of(|| {
        drop(probe.fish_for_message(Duration::ZERO, "", |_| FishingOutcome::ContinueAndIgnore));
      })
      .starts_with("timeout (0ns) during fishForMessage, seen messages []"),
      | Call::FishRefused => {
        self.fish(waiting, || FishingOutcome::Fail(REFUSAL.to_owned())) == format!("{REFUSAL}, hint: ")
      },
      | Call::FisherPanics => self.fish(waiting, || panic!("{REFUSAL}")) == REFUSAL,
      | Call::TellOtherType => {
        probe.actor_ref().unsafe_upcast::<Box<Value>>().tell(Box::new(values.next()));
        self.kit.system().classic().downgrade().run_until_idle();
        self.fish(usize::MAX, || FishingOutcome::Continue).starts_with("Unexpected message a message of type ")
      },
      | Call::BlockTooQuick => {
        is_too_quick(&failure_of(|| drop(probe.within(too_long(), too_long(), || values.next()))))
      },
      | Call::BlockTooSlow => is_too_slow(&failure_of(|| {
        drop(probe.within_max(LIMIT, || {
          exceed_the_limit();
          values.next()
        }));
      })),
      // The functions own the value.
      | Call::BlockTooLate => {
        let (min, value) = (too_long() * 2, values.next());
        failure_of(|| probe.within_max(LIMIT, || probe.within(min, min, move || value.look())))
          .starts_with("required min time")
      },
      | Call::AssertGivesUp => {
        let value = values.next();
        failure_of(|| {
          probe.await_assert(Duration::ZERO, LIMIT, move || {
            value.look();
            panic!("{REFUSAL}");
          });
        }) == REFUSAL
      },
      | other => unknown(other),
    }
  }

  fn close_before_its_system(self: Box<Self>) {
    let Self { mut kit, probe } = *self;
    drop(probe);
    kit.shutdown_test_kit();
  }

  fn close_after_its_system(self: Box<Self>) {
    let Self { mut kit, probe } = *self;
    kit.shutdown_test_kit();
    drop(kit);
    drop(probe);
  }

  fn close_after_its_actor(self: Box<Self>) {
    self.probe.stop();
    self.kit.system().classic().downgrade().run_until_idle();
    self.close_before_its_system();
  }
}
