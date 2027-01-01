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

//! What becomes of a task that an executor refuses.

use fraktor_actor_port::{ExecutionFailure, Runnable};

use super::Refusal;

/// Hands `task` over with `hand_over`, and once more when it is refused, as
/// `Dispatcher.executeTask` does (`Dispatcher.scala:103-118`). When it is refused again,
/// `report` gets the first refusal, which is the one that Pekko logs. Nobody hears of the first one
/// when the second try succeeds.
///
/// # Errors
///
/// Returns the second refusal, with the task, as Pekko throws it. A task that the executor keeps without
/// a thread is not handed over again.
pub(super) fn execute_twice(
  task: Runnable,
  hand_over: impl Fn(Runnable) -> Result<(), ExecutionFailure>,
  report: impl FnOnce(Refusal),
) -> Result<(), ExecutionFailure> {
  let (task, first) = match hand_over(task) {
    | Err(ExecutionFailure::Rejected(refused)) => Refusal::split(refused),
    | other => return other,
  };
  match hand_over(task) {
    | Err(ExecutionFailure::Rejected(refused)) => {
      let (task, second) = Refusal::split(refused);
      report(first);
      Err(second.into_rejection().with_task(task).into())
    },
    | other => other,
  }
}
