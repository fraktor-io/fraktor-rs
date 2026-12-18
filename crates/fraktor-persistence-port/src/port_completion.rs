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

//! One-shot non-blocking completion callback token for sans-IO persistence ports.

use alloc::boxed::Box;
use core::fmt;

/// One-shot completion callback delivered by a persistence plugin when an operation finishes.
///
/// Both synchronous bridges (`Sync*Backend`) and asynchronous bridges (`Async*Backend`) accept
/// `PortCompletion<T>` without introducing `async` or `Future` into `fraktor-persistence-port`
/// or `fraktor-persistence-kernel`.
pub struct PortCompletion<T> {
  callback: Box<dyn FnOnce(T) + Send + 'static>,
}

impl<T> PortCompletion<T> {
  /// Wraps a one-shot callback invoked when the port operation completes.
  #[must_use]
  pub fn new<F>(callback: F) -> Self
  where
    F: FnOnce(T) + Send + 'static,
  {
    Self { callback: Box::new(callback) }
  }

  /// Completes the operation and delivers `value` to the registered callback.
  pub fn complete(self, value: T) {
    (self.callback)(value);
  }
}

impl<T> fmt::Debug for PortCompletion<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("PortCompletion(..)")
  }
}
