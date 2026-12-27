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

use fraktor_actor_port::{ExecutionFailure, RejectedExecution, Runnable};

/// Hands `task` over with `hand_over`, and once more when it is refused, as
/// `Dispatcher.executeTask` does (`Dispatcher.scala:103-118`). When it is refused again,
/// `report` gets the first refusal, which is the one that Pekko logs.
///
/// # Errors
///
/// Returns the second refusal, with the task, as Pekko throws it. A task that the executor keeps without
/// a thread is not handed over again.
pub(super) fn execute_twice(
  task: Runnable,
  hand_over: impl Fn(Runnable) -> Result<(), ExecutionFailure>,
  report: impl FnOnce(RejectedExecution),
) -> Result<(), ExecutionFailure> {
  let (task, first) = match hand_over(task) {
    | Err(ExecutionFailure::Rejected(refused)) => refused.split_task(),
    | other => return other,
  };
  let again = hand_over(task);
  if matches!(again, Err(ExecutionFailure::Rejected(_))) {
    report(first);
  }
  again
}
