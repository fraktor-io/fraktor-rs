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

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/InteractionPatternsTest.java`.
//!
//! Currently covers `testPipeToSelf` (`InteractionPatternsTest.java:655-736,775-798`).
//! The Java `AbstractBehavior` sample is modeled with `ExtensibleBehavior` and
//! `CompletionStage<Done>` is modeled as a Rust future yielding `Result<Done, String>`.

use std::{
  future::{ready, Future},
  pin::Pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, ExtensibleBehavior, Signal},
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Done;

type UpdateFuture = Pin<Box<dyn Future<Output = Result<Done, String>> + Send>>;

trait CustomerDataAccess: Send + Sync {
  fn update(&self, customer: Customer) -> UpdateFuture;
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Customer {
  id: String,
  version: i64,
  name: String,
  address: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum OperationResult {
  UpdateSuccess(String),
  UpdateFailure { id: String, reason: String },
}

enum Command {
  Update { customer: Customer, reply_to: ActorRef<OperationResult> },
  WrappedUpdateResult { result: OperationResult, reply_to: ActorRef<OperationResult> },
}

const MAX_OPERATIONS_IN_PROGRESS: usize = 10;

struct CustomerRepository {
  data_access: Arc<dyn CustomerDataAccess>,
  operations_in_progress: AtomicUsize,
}

impl CustomerRepository {
  fn create(data_access: Arc<dyn CustomerDataAccess>) -> Behavior<Command> {
    Behaviors::setup(move |_context| {
      Behavior::from_extensible(Arc::new(Self {
        data_access: Arc::clone(&data_access),
        operations_in_progress: AtomicUsize::new(0),
      }))
    })
  }

  fn on_update(
    &self,
    context: &mut dyn ActorContext<Command>,
    customer: Customer,
    reply_to: ActorRef<OperationResult>,
  ) -> Behavior<Command> {
    if self.operations_in_progress.load(Ordering::SeqCst) == MAX_OPERATIONS_IN_PROGRESS {
      reply_to.tell(OperationResult::UpdateFailure {
        id: customer.id,
        reason: format!("Max {MAX_OPERATIONS_IN_PROGRESS} concurrent operations supported"),
      });
    } else {
      self.operations_in_progress.fetch_add(1, Ordering::SeqCst);
      let id = customer.id.clone();
      let future_result = self.data_access.update(customer);
      context.pipe_to_self(future_result, move |result| match result {
        | Ok(_) => Command::WrappedUpdateResult { result: OperationResult::UpdateSuccess(id), reply_to },
        | Err(reason) => Command::WrappedUpdateResult {
          result: OperationResult::UpdateFailure { id, reason: reason.to_string() },
          reply_to,
        },
      });
    }
    Behaviors::same()
  }

  fn on_update_result(&self, result: OperationResult, reply_to: ActorRef<OperationResult>) -> Behavior<Command> {
    self.operations_in_progress.fetch_sub(1, Ordering::SeqCst);
    reply_to.tell(result);
    Behaviors::same()
  }
}

impl ExtensibleBehavior<Command> for CustomerRepository {
  fn receive(
    &self,
    context: &mut dyn ActorContext<Command>,
    command: Command,
  ) -> Result<Behavior<Command>, ActorError> {
    let next = match command {
      | Command::Update { customer, reply_to } => self.on_update(context, customer, reply_to),
      | Command::WrappedUpdateResult { result, reply_to } => self.on_update_result(result, reply_to),
    };
    Ok(next)
  }

  fn receive_signal(
    &self,
    _context: &mut dyn ActorContext<Command>,
    _signal: &Signal,
  ) -> Result<Behavior<Command>, ActorError> {
    Ok(Behaviors::same())
  }
}

struct SuccessfulCustomerDataAccess;

impl CustomerDataAccess for SuccessfulCustomerDataAccess {
  fn update(&self, _customer: Customer) -> UpdateFuture {
    Box::pin(ready(Ok(Done)))
  }
}

// `InteractionPatternsTest.testPipeToSelf`
// (InteractionPatternsTest.java:775-798).
#[test]
fn test_pipe_to_self() {
  let kit = ActorTestKit::new("InteractionPatternsTest");
  let data_access: Arc<dyn CustomerDataAccess> = Arc::new(SuccessfulCustomerDataAccess);
  let repository = kit.spawn(CustomerRepository::create(data_access));
  let probe: TestProbe<OperationResult> = kit.create_test_probe();

  repository.tell(Command::Update {
    customer: Customer {
      id: "123".to_owned(),
      version: 1,
      name: "Alice".to_owned(),
      address: "Fairy tail road 7".to_owned(),
    },
    reply_to: probe.actor_ref().clone(),
  });

  match probe.receive_message() {
    | OperationResult::UpdateSuccess(id) => assert_eq!(id, "123"),
    | other => panic!("expected UpdateSuccess, got {other:?}"),
  }
}
