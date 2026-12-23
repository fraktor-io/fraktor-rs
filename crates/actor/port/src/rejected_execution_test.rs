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

//! Tests for what a refusal carries.

extern crate std;

use alloc::boxed::Box;
use alloc::string::ToString;
use alloc::sync::Arc;
use core::error::Error;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::RejectedExecution;
use crate::runnable::Runnable;

#[test]
fn the_refused_task_comes_back_with_or_without_a_cause() {
  for cause in [None, Some("no thread")] {
    let runs = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&runs);
    let mut refused = RejectedExecution::new(Runnable::new(move || {
      count.fetch_add(1, Ordering::Relaxed);
    }));
    if let Some(cause) = cause {
      refused = refused.with_cause(cause.into());
    }

    refused.into_task().run();

    assert_eq!(runs.load(Ordering::Relaxed), 1, "with the cause {cause:?}");
  }
}

#[test]
fn a_refusal_without_a_cause_names_none() {
  let refused = RejectedExecution::new(Runnable::new(|| {}));

  assert!(refused.cause().is_none());
  assert!(refused.source().is_none());
  assert_eq!(refused.to_string(), "the executor refused the task");
}

#[test]
fn a_refusal_names_the_error_that_caused_it() {
  let cause = Box::new(io::Error::from(io::ErrorKind::OutOfMemory));
  let refused = RejectedExecution::new(Runnable::new(|| {})).with_cause(cause);

  let named = refused.cause().and_then(|cause| cause.downcast_ref::<io::Error>()).map(io::Error::kind);
  assert_eq!(named, Some(io::ErrorKind::OutOfMemory));
  let source = refused.source().and_then(|source| source.downcast_ref::<io::Error>()).map(io::Error::kind);
  assert_eq!(source, Some(io::ErrorKind::OutOfMemory));
  assert_eq!(refused.to_string(), "the executor refused the task", "a report prints the source by itself");
}
