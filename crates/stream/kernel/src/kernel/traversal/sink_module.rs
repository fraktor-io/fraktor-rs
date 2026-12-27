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

//! A sink that takes a [`Publisher`] rather than being a stage (`impl/Sinks.scala:51-81`).

use alloc::boxed::Box;
use core::{any::Any, fmt};

use super::MatValue;
use crate::kernel::{
  boundary::{Publisher, TypedPublisher},
  error::StreamError,
  stage::CreateContext,
  sync::Arc,
};

type ErasedSource = Arc<dyn Publisher<Box<dyn Any + Send>>>;
type TakeErasedFn = Box<dyn FnOnce(ErasedSource) -> Result<(), StreamError> + Send>;
type CreateSinkFn = dyn Fn(&CreateContext<'_>) -> Result<(TakeErasedFn, MatValue), StreamError> + Send + Sync;

/// Creates the consumer of a publisher and a materialized value for each materialization
/// (`SinkModule.create`).
///
/// The module is an island of its own that no actor runs: it takes the publisher of its upstream
/// (`SinkModulePhase`, `PhasedFusingActorMaterializer.scala:931-963`).
#[derive(Clone)]
pub struct SinkModule {
  create: Arc<CreateSinkFn>,
}

impl SinkModule {
  /// `create` returns the function that takes the upstream publisher (`takePublisher`).
  pub(crate) fn new<In: Send + 'static, Mat: Send + 'static>(
    create: impl Fn(
        &CreateContext<'_>,
      ) -> Result<(Box<dyn FnOnce(Arc<dyn Publisher<In>>) -> Result<(), StreamError> + Send>, Mat), StreamError>
      + Send
      + Sync
      + 'static,
  ) -> Self {
    let erased: Box<CreateSinkFn> = Box::new(move |cx| {
      let (take, mat) = create(cx)?;
      let take: TakeErasedFn = Box::new(move |publisher| take(TypedPublisher::of(publisher)));
      Ok((take, MatValue::new(mat)))
    });
    Self { create: Arc::from(erased) }
  }

  pub(crate) fn create(&self, cx: &CreateContext<'_>) -> Result<(TakeErasedFn, MatValue), StreamError> {
    (self.create)(cx)
  }
}

impl fmt::Debug for SinkModule {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("SinkModule")
  }
}
