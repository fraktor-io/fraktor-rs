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

use crate::kernel::dispatch::calling_thread::ManualExecutor;
use alloc::{format, string::String};

use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::{
  death_watch_executor, deliver_subscription_notice, Envelope, EventStreamBus, Executor, Kill, ManualTask, Message,
};
use crate::kernel::{
  event::UnsubscriberNotice,
  tests::{assert_rejects_mutants, run_mbt, TraceMutant},
};

use std::io;
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct DeliveryOrder {
  first: String,
}

struct DeliveryOrderDriver {
  executor: Executor,
  observed: DeliveryOrder,
}

impl DeliveryOrderDriver {
  fn init(&mut self) {
    let mut executor = death_watch_executor();
    let guardian = executor.user_guardian().clone();
    let subscriber = executor.dead_letters();
    let bus = EventStreamBus::new();
    bus.set_debug(true);
    deliver_subscription_notice(&mut executor, &guardian, &subscriber, true, &bus);
    assert!(executor.take_unsubscriber_debug().is_some());
    deliver_subscription_notice(&mut executor, &guardian, &subscriber, true, &bus);
    executor.manual.submit(ManualTask::Envelope(Envelope::new(guardian, Message::new(Kill), subscriber)));

    self.executor = executor;
    self.observed.first = "none".into();
  }

  fn take_next(&mut self) -> Result {
    let (task, _turn) = ManualExecutor::pop(&self.executor.manual).expect("a user turn is ready");
    let ManualTask::Envelope(envelope) = task.into_parts().1 else {
      return Err(io::Error::other("expected an envelope to /user").into());
    };
    let message = envelope.message();
    self.observed.first = if message.is::<UnsubscriberNotice>() {
      "register".into()
    } else if message.is::<Kill>() {
      "kill".into()
    } else {
      return Err(io::Error::other("expected a subscription notice or Kill").into());
    };
    Ok(())
  }
}

impl State<DeliveryOrderDriver> for DeliveryOrder {
  fn from_driver(driver: &DeliveryOrderDriver) -> Result<Self> {
    Ok(driver.observed.clone())
  }
}

impl Driver for DeliveryOrderDriver {
  type State = DeliveryOrder;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" => self.init(),
      | "finishPublication" => self.executor.complete_debug(self.executor.user_guardian()),
      | "takeNext" => self.take_next()?,
      | action => return Err(io::Error::other(format!("unexpected action {action}")).into()),
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unsubscriber_delivery_order_matches_quint_spec() {
  let driver =
    DeliveryOrderDriver { executor: death_watch_executor(), observed: DeliveryOrder { first: "none".into() } };
  run_mbt(
    "unsubscriber_delivery_order_matches_quint_spec",
    "../../crates/actor/bundle/specs/unsubscriber_delivery_order.qnt",
    None,
    "0x488",
    1,
    3,
    driver,
  );
}

type Mutant = TraceMutant<'static, DeliveryOrder>;

// Negative control (#860): the Kill queued behind the Register is taken
// first, and the real unsubscriber rejects that trace.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unsubscriber_delivery_order_rejects_each_mutant() {
  assert_rejects_mutants(
    "unsubscriber_delivery_order_matches_quint_spec",
    "../../crates/actor/bundle/specs/unsubscriber_delivery_order.qnt",
    None,
    ("0x488", 1, 3),
    &[Mutant {
      name: "kill-overtakes-register",
      from: "pending' = [\"register\", \"kill\"],",
      to: "pending' = [\"kill\", \"register\"],",
      differs: |model, rust| model.first != rust.first,
    }],
    || DeliveryOrderDriver { executor: death_watch_executor(), observed: DeliveryOrder { first: "none".into() } },
  );
}
