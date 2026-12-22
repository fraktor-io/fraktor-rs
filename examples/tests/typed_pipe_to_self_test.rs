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

//! Integration tests for the typed `pipeToSelf` interaction pattern example.

use std::{
  collections::VecDeque,
  future::{ready, Future},
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::typed_pipe_to_self::{
  customer_repository, Command, Customer, CustomerDataAccess, Done, UpdateFuture, UpdateResult,
  MAX_OPERATIONS_IN_PROGRESS,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn quiet_kit(name: &str) -> ActorTestKit {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  ActorTestKit::with_setup(name, setup)
}

fn sample_customer(id: &str) -> Customer {
  Customer { id: id.to_owned(), version: 1, name: "Alice".to_owned(), address: "Fairy tail road 7".to_owned() }
}

struct ResultDataAccess(Result<Done, String>);

impl CustomerDataAccess for ResultDataAccess {
  fn update(&self, _value: Customer) -> UpdateFuture {
    Box::pin(ready(self.0.clone()))
  }
}

#[derive(Default)]
struct GateState {
  outcome: Option<Result<Done, String>>,
  waker: Option<Waker>,
}

#[derive(Clone, Default)]
struct ManualGate {
  state: Arc<Mutex<GateState>>,
}

impl ManualGate {
  fn resolve(&self, outcome: Result<Done, String>) {
    let waker = {
      let mut guard = self.state.lock().expect("gate lock");
      guard.outcome = Some(outcome);
      guard.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

impl Future for ManualGate {
  type Output = Result<Done, String>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let mut guard = self.state.lock().expect("gate lock");
    if let Some(outcome) = guard.outcome.take() {
      Poll::Ready(outcome)
    } else {
      guard.waker = Some(cx.waker().clone());
      Poll::Pending
    }
  }
}

struct GatedDataAccess {
  gates: Mutex<VecDeque<ManualGate>>,
}

impl GatedDataAccess {
  fn new(gates: Vec<ManualGate>) -> Self {
    Self { gates: Mutex::new(VecDeque::from(gates)) }
  }
}

impl CustomerDataAccess for GatedDataAccess {
  fn update(&self, _value: Customer) -> UpdateFuture {
    let gate = self.gates.lock().expect("gates lock").pop_front().expect("test supplies enough gates");
    Box::pin(gate)
  }
}

#[test]
fn customer_repository_pipes_successful_update_to_self() {
  let mut kit = quiet_kit("PipeToSelfSuccess");
  let data_access: Arc<dyn CustomerDataAccess> = Arc::new(ResultDataAccess(Ok(Done)));
  let repository = kit.spawn(customer_repository(data_access));
  let probe = kit.create_test_probe::<UpdateResult>();
  let timeout = Duration::from_secs(3);

  repository.tell(Command::Update { value: sample_customer("123"), reply_to: probe.actor_ref().clone() });
  probe.expect_message_within(timeout, UpdateResult::UpdateSuccess("123".to_owned()));

  kit.shutdown_test_kit();
}

#[test]
fn customer_repository_pipes_failed_update_to_self() {
  let mut kit = quiet_kit("PipeToSelfFailure");
  let data_access: Arc<dyn CustomerDataAccess> = Arc::new(ResultDataAccess(Err("database unavailable".to_owned())));
  let repository = kit.spawn(customer_repository(data_access));
  let probe = kit.create_test_probe::<UpdateResult>();
  let timeout = Duration::from_secs(3);

  repository.tell(Command::Update { value: sample_customer("456"), reply_to: probe.actor_ref().clone() });
  probe.expect_message_within(
    timeout,
    UpdateResult::UpdateFailure { id: "456".to_owned(), reason: "database unavailable".to_owned() },
  );

  kit.shutdown_test_kit();
}

#[test]
fn customer_repository_rejects_beyond_concurrency_limit_and_recovers_after_completion() {
  let mut kit = quiet_kit("PipeToSelfConcurrencyLimit");
  let gates: Vec<ManualGate> = (0..=MAX_OPERATIONS_IN_PROGRESS).map(|_| ManualGate::default()).collect();
  let data_access: Arc<dyn CustomerDataAccess> = Arc::new(GatedDataAccess::new(gates.clone()));
  let repository = kit.spawn(customer_repository(data_access));
  let probe = kit.create_test_probe::<UpdateResult>();
  let timeout = Duration::from_secs(3);

  for index in 0..MAX_OPERATIONS_IN_PROGRESS {
    repository
      .tell(Command::Update { value: sample_customer(&format!("cust-{index}")), reply_to: probe.actor_ref().clone() });
  }

  repository.tell(Command::Update { value: sample_customer("overflow"), reply_to: probe.actor_ref().clone() });
  probe.expect_message_within(
    timeout,
    UpdateResult::UpdateFailure {
      id: "overflow".to_owned(),
      reason: format!("Max {MAX_OPERATIONS_IN_PROGRESS} concurrent operations supported"),
    },
  );

  gates[0].resolve(Ok(Done));
  probe.expect_message_within(timeout, UpdateResult::UpdateSuccess("cust-0".to_owned()));

  repository.tell(Command::Update { value: sample_customer("recovered"), reply_to: probe.actor_ref().clone() });
  gates[MAX_OPERATIONS_IN_PROGRESS].resolve(Ok(Done));
  probe.expect_message_within(timeout, UpdateResult::UpdateSuccess("recovered".to_owned()));

  for gate in gates.iter().take(MAX_OPERATIONS_IN_PROGRESS).skip(1) {
    gate.resolve(Ok(Done));
  }
  let _remaining = probe.receive_messages(MAX_OPERATIONS_IN_PROGRESS - 1);

  kit.shutdown_test_kit();
}
