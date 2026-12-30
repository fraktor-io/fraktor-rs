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

//! Reusable `Sink.foreach` (`Sink.scala:343-344`), materializing a fresh [`SinkCompletion`] per
//! materialization.

use alloc::boxed::Box;

use super::{completion_callback::CompletionCallback, on_complete_sink::draining_logic, SinkCompletion};
use crate::kernel::operators::SinkStage;
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  stage::{CreateContext, StageLogic},
  sync::Arc,
};

type ForeachFn<T> = Arc<dyn Fn(T) + Send + Sync>;

/// Calls a procedure for each element and materializes a [`SinkCompletion`] per run.
pub struct ForeachSink<T> {
  f: ForeachFn<T>,
  label: &'static str,
  attributes: Attributes,
}

impl<T> Clone for ForeachSink<T> {
  fn clone(&self) -> Self {
    Self { f: self.f.clone(), label: self.label, attributes: self.attributes.clone() }
  }
}

impl<T: Send + 'static> ForeachSink<T> {
  /// Creates a reusable `Sink.foreach(f)`.
  #[must_use]
  pub fn new(f: impl Fn(T) + Send + Sync + 'static) -> Self {
    let f: ForeachFn<T> = Arc::from(Box::new(f) as Box<dyn Fn(T) + Send + Sync>);
    Self { f, label: "foreachSink", attributes: Attributes::none() }
  }

  /// Creates the `Sink.ignore` draining stage (`GraphStages.scala:442-476`).
  #[must_use]
  pub(crate) fn ignore() -> Self {
    let f: ForeachFn<T> = Arc::from(Box::new(drop::<T>) as Box<dyn Fn(T) + Send + Sync>);
    Self { f, label: "ignoreSink", attributes: Attributes::none() }
  }

  /// Adds `attributes` (for example a supervision strategy) to this sink.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

impl<T: Send + 'static> SinkStage for ForeachSink<T> {
  type Mat = SinkCompletion;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let completion = SinkCompletion::new();
    let callback = CompletionCallback::from_sink(completion.clone());
    let logic = draining_logic::<T>(in_conn, self.label, &effective, callback, Some(self.f.clone()));
    Ok((logic, completion))
  }
}
