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

//! Reusable `Sink.ignore` (`GraphStages.scala:442-476`), materializing a fresh [`SinkCompletion`] per
//! materialization.

use core::marker::PhantomData;

use super::{completion_callback::CompletionCallback, on_complete_sink::draining_logic, SinkCompletion};
use crate::kernel::operators::SinkStage;
use crate::kernel::{
  error::StreamError,
  stage::{CreateContext, StageLogic},
};

/// Discards every element and materializes a [`SinkCompletion`] per run.
///
/// Its name gives the inlet the name `Ignore.in`, as in Pekko (`GraphStages.scala:444`).
pub(crate) struct IgnoreStage<T>(PhantomData<fn(T)>);

impl<T> IgnoreStage<T> {
  pub(crate) const fn new() -> Self {
    Self(PhantomData)
  }
}

impl<T: Send + 'static> SinkStage for IgnoreStage<T> {
  type Mat = SinkCompletion;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let completion = SinkCompletion::new();
    let callback = CompletionCallback::from_sink(completion.clone());
    Ok((draining_logic::<T>(in_conn, "ignoreSink", cx.inherited(), callback, None), completion))
  }
}
