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

//! Unit tests for the two ways in which an executor fails.

use alloc::string::ToString;
use core::error::Error;

use super::ExecutionFailure;
use crate::rejected_execution::RejectedExecution;
use crate::runnable::Runnable;
use crate::thread::NoThread;

#[test]
fn a_failure_reads_as_the_refusal_it_holds() {
  let rejected: ExecutionFailure = RejectedExecution::new(Runnable::new(|| {})).with_cause("shut down".into()).into();
  let no_thread: ExecutionFailure = NoThread::new("too many threads".into()).into();

  assert!(matches!(rejected, ExecutionFailure::Rejected(_)));
  assert!(matches!(no_thread, ExecutionFailure::NoThread(_)));
  assert_eq!(rejected.to_string(), "the executor refused the task");
  assert_eq!(no_thread.to_string(), "unable to start a thread: too many threads");
  assert_eq!(rejected.source().map(ToString::to_string).as_deref(), Some("shut down"));
  assert_eq!(no_thread.source().map(ToString::to_string).as_deref(), Some("too many threads"));
}
