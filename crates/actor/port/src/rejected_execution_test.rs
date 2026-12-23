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

//! Unit tests for a refused task.

use alloc::boxed::Box;
use core::error::Error;
use core::fmt;

use super::RejectedExecution;

#[derive(Debug)]
struct NoThread;

impl fmt::Display for NoThread {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("no thread starts")
  }
}

impl Error for NoThread {}

#[test]
fn a_refusal_without_a_cause_names_none() {
  let refused = RejectedExecution::new(Box::new(|| {}));

  assert!(refused.cause().is_none());
  assert!(refused.source().is_none());
}

#[test]
fn a_refusal_keeps_its_cause() {
  let refused = RejectedExecution::new(Box::new(|| {})).with_cause(Box::new(NoThread));

  assert!(refused.cause().is_some_and(|cause| cause.is::<NoThread>()));
  assert!(refused.source().is_some_and(|cause| cause.is::<NoThread>()));
}
