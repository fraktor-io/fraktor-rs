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

//! `ActorContext::pipe_to_self` interaction pattern for bridging asynchronous
//! `Future` results safely back into an actor's message protocol while bounding
//! concurrent in-flight operations.

mod command;
mod customer;
mod customer_data_access;
mod done;
mod update_result;
mod wrapped_update_result_payload;

use std::sync::Arc;

pub use command::Command;
pub use customer::Customer;
pub use customer_data_access::{CustomerDataAccess, UpdateFuture};
pub use done::Done;
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};
pub use update_result::UpdateResult;
pub use wrapped_update_result_payload::WrappedUpdateResultPayload;

/// Maximum number of concurrent asynchronous updates allowed in flight.
pub const MAX_OPERATIONS_IN_PROGRESS: usize = 10;

/// Creates a customer repository actor that pipes `CustomerDataAccess::update`
/// futures back to itself and rejects updates beyond [`MAX_OPERATIONS_IN_PROGRESS`].
pub fn customer_repository(data_access: Arc<dyn CustomerDataAccess>) -> Behavior<Command> {
  next(data_access, 0)
}

fn next(data_access: Arc<dyn CustomerDataAccess>, operations_in_progress: usize) -> Behavior<Command> {
  Behaviors::receive(move |ctx, command| match command {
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
        ctx.pipe_to_self(future_result, move |result| match result {
          | Ok(Done) => Command::WrappedUpdateResult(WrappedUpdateResultPayload {
            result: UpdateResult::UpdateSuccess(id),
            reply_to,
          }),
          | Err(reason) => Command::WrappedUpdateResult(WrappedUpdateResultPayload {
            result: UpdateResult::UpdateFailure { id, reason: reason.to_string() },
            reply_to,
          }),
        });
        next(Arc::clone(&data_access), operations_in_progress + 1)
      }
    },
    | Command::WrappedUpdateResult(WrappedUpdateResultPayload { result, reply_to }) => {
      reply_to.tell(result);
      next(Arc::clone(&data_access), operations_in_progress - 1)
    },
  })
}
