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

//! `Sink.foreach` (`Sink.scala`), completing a callback like its materialized `Future[Done]`.

use alloc::boxed::Box;

use super::{completion_callback::CompletionCallback, on_complete_sink::draining_logic, SinkStage};
use crate::kernel::{attributes::Attributes, error::StreamError, stage::StageLogic};

/// Calls a procedure for each element and reports the stream's terminal signal once.
pub struct ForeachSink<T> {
  f: Box<dyn FnMut(T) + Send>,
  callback: CompletionCallback,
  attributes: Attributes,
}

impl<T: Send + 'static> ForeachSink<T> {
  /// Creates a `Sink.foreach(f)` whose `Future[Done]` is observed through `on_done`.
  #[must_use]
  pub fn new(
    f: impl FnMut(T) + Send + 'static,
    on_done: impl FnOnce(Result<(), StreamError>) + Send + 'static,
  ) -> Self {
    Self { f: Box::new(f), callback: CompletionCallback::new(on_done), attributes: Attributes::none() }
  }

  /// Adds `attributes` (for example a supervision strategy) to this sink.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

impl<T: Send + 'static> SinkStage for ForeachSink<T> {
  fn create_logic(self: Box<Self>, in_conn: usize, inherited: &Attributes) -> StageLogic {
    let effective = inherited.and(&self.attributes);
    draining_logic::<T>(in_conn, "foreachSink", &effective, self.callback, Some(self.f))
  }
}
