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

//! Unit tests for a thread that did not start.

use alloc::boxed::Box;
use alloc::string::ToString;
use core::error::Error;
use core::fmt;

use super::NoThread;

#[derive(Debug)]
struct Exhausted;

impl fmt::Display for Exhausted {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("too many threads")
  }
}

impl Error for Exhausted {}

#[test]
fn a_refusal_keeps_its_cause() {
  let refused = NoThread::new(Box::new(Exhausted));

  assert!(refused.cause().is::<Exhausted>());
  assert!(refused.source().is_some_and(|cause| cause.is::<Exhausted>()));
  assert_eq!(refused.to_string(), "unable to start a thread: too many threads");
}
