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

//! Per-materialization result handle materialized by [`GraphSeqSink`](crate::testkit::graph::GraphSeqSink).

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

/// Elements and terminal signal collected by one materialization of [`GraphSeqSink`](crate::testkit::graph::GraphSeqSink).
pub struct GraphSeqResult<T> {
  elements: Arc<Mutex<DropOneByOne<Vec<T>>>>,
  terminal: Arc<Mutex<Option<Result<(), String>>>>,
}

impl<T> Clone for GraphSeqResult<T> {
  fn clone(&self) -> Self {
    Self { elements: self.elements.clone(), terminal: self.terminal.clone() }
  }
}

impl<T> GraphSeqResult<T> {
  pub(crate) fn new() -> Self {
    Self { elements: Arc::new(Mutex::new(DropOneByOne(Vec::new()))), terminal: Arc::new(Mutex::new(None)) }
  }

  pub(crate) fn push(&self, element: T) {
    self.elements.lock().unwrap_or_else(|e| e.into_inner()).push(element);
  }

  pub(crate) fn set_terminal(&self, outcome: Result<(), String>) {
    *self.terminal.lock().unwrap_or_else(|e| e.into_inner()) = Some(outcome);
  }

  /// Returns the terminal signal: `Some(Ok(()))` on completion, `Some(Err(message))` on failure.
  #[must_use]
  pub fn terminal(&self) -> Option<Result<(), String>> {
    self.terminal.lock().unwrap_or_else(|e| e.into_inner()).clone()
  }
}

impl<T: Clone> GraphSeqResult<T> {
  /// Returns the elements received so far.
  #[must_use]
  pub fn elements(&self) -> Vec<T> {
    self.elements.lock().unwrap_or_else(|e| e.into_inner()).0.clone()
  }
}
