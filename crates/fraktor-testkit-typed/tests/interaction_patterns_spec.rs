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
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`.
//!
//! Currently covers the `pipeToSelf` documentation sample
//! (`InteractionPatternsSpec.scala:594-656`). Scala `Future[Done]` is modeled
//! as a Rust future yielding `Result<Done, String>`, matching `ActorContext::pipe_to_self`.

use std::{
  future::{ready, Future},
  pin::Pin,
  sync::Arc,
};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Done;

type UpdateFuture = Pin<Box<dyn Future<Output = Result<Done, String>> + Send>>;

trait CustomerDataAccess: Send + Sync {
  fn update(&self, value: Customer) -> UpdateFuture;
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Customer {
  id: String,
  version: i64,
  name: String,
  address: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum UpdateResult {
  UpdateSuccess(String),
  UpdateFailure { id: String, reason: String },
}

enum Command {
  Update { value: Customer, reply_to: ActorRef<UpdateResult> },
  WrappedUpdateResult { result: UpdateResult, reply_to: ActorRef<UpdateResult> },
}

const MAX_OPERATIONS_IN_PROGRESS: usize = 10;

fn customer_repository(data_access: Arc<dyn CustomerDataAccess>) -> Behavior<Command> {
  next(data_access, 0)
}

fn next(data_access: Arc<dyn CustomerDataAccess>, operations_in_progress: usize) -> Behavior<Command> {
  Behaviors::receive(move |context, command| match command {
    | Command::Update { value, reply_to } => {
      if operations_in_progress == MAX_OPERATIONS_IN_PROGRESS {
        reply_to.tell(UpdateResult::UpdateFailure {
          id: value.id,
          reason: format!("Max {MAX_OPERATIONS_IN_PROGRESS} concurrent operations supported"),
        });
        Behaviors::same()
      } else {
        let id = value.id.clone();
        let future_result = data_access.update(value);
        context.pipe_to_self(future_result, move |result| match result {
          | Ok(_) => Command::WrappedUpdateResult { result: UpdateResult::UpdateSuccess(id), reply_to },
          | Err(reason) => {
            Command::WrappedUpdateResult { result: UpdateResult::UpdateFailure { id, reason }, reply_to }
          },
        });
        next(Arc::clone(&data_access), operations_in_progress + 1)
      }
    },
    | Command::WrappedUpdateResult { result, reply_to } => {
      reply_to.tell(result);
      next(Arc::clone(&data_access), operations_in_progress - 1)
    },
  })
}

struct SuccessfulCustomerDataAccess;

impl CustomerDataAccess for SuccessfulCustomerDataAccess {
  fn update(&self, _value: Customer) -> UpdateFuture {
    Box::pin(ready(Ok(Done)))
  }
}

// "InteractionPatternsSpec" must "contain a sample for pipeToSelf"
// (InteractionPatternsSpec.scala:594-656).
#[test]
fn contain_a_sample_for_pipe_to_self() {
  let kit = ActorTestKit::new("InteractionPatternsSpec");
  let data_access: Arc<dyn CustomerDataAccess> = Arc::new(SuccessfulCustomerDataAccess);
  let repository = kit.spawn(customer_repository(data_access));
  let probe: TestProbe<UpdateResult> = kit.create_test_probe();

  repository.tell(Command::Update {
    value: Customer {
      id: "123".to_owned(),
      version: 1,
      name: "Alice".to_owned(),
      address: "Fairy tail road 7".to_owned(),
    },
    reply_to: probe.actor_ref().clone(),
  });

  probe.expect_message(UpdateResult::UpdateSuccess("123".to_owned()));
}
