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

//! A source that is a [`Publisher`] rather than a stage (`impl/Modules.scala:30-55`).

use alloc::boxed::Box;
use core::{any::Any, fmt};

use super::MatValue;
use crate::kernel::{
  boundary::{ErasedPublisher, Publisher},
  error::StreamError,
  stage::CreateContext,
  sync::Arc,
};

type ErasedSource = Arc<dyn Publisher<Box<dyn Any + Send>>>;
type CreateSourceFn = dyn Fn(&CreateContext<'_>) -> Result<(ErasedSource, MatValue), StreamError> + Send + Sync;

/// Creates a publisher and a materialized value for each materialization (`SourceModule.create`).
///
/// The module is an island of its own that no actor runs: the island of its consumer subscribes to the
/// publisher (`SourceModulePhase`, `PhasedFusingActorMaterializer.scala:899-921`).
#[derive(Clone)]
pub struct SourceModule {
  create: Arc<CreateSourceFn>,
}

impl SourceModule {
  pub(crate) fn new<Out: Send + 'static, Mat: Send + 'static>(
    create: impl Fn(&CreateContext<'_>) -> Result<(Arc<dyn Publisher<Out>>, Mat), StreamError> + Send + Sync + 'static,
  ) -> Self {
    let erased: Box<CreateSourceFn> = Box::new(move |cx| {
      let (publisher, mat) = create(cx)?;
      Ok((ErasedPublisher::erase(publisher), MatValue::new(mat)))
    });
    Self { create: Arc::from(erased) }
  }

  pub(crate) fn create(&self, cx: &CreateContext<'_>) -> Result<(ErasedSource, MatValue), StreamError> {
    (self.create)(cx)
  }
}

impl fmt::Debug for SourceModule {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("SourceModule")
  }
}
