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

//! The pass-through handlers of a kill switch stage (`KillSwitch.scala:94-95,307-308`).

use core::marker::PhantomData;

use crate::kernel::{
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext},
};

/// Passes every element through unmodified.
pub(crate) struct KillSwitchHandler<T> {
  _element: PhantomData<fn() -> T>,
}

impl<T> KillSwitchHandler<T> {
  pub(crate) const fn new() -> Self {
    Self { _element: PhantomData }
  }
}

impl<T: Send + 'static> InHandler for KillSwitchHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(InletId::new(0))?;
    cx.push(OutletId::new(0), element).map_err(StreamError::from_protocol)
  }
}

impl<T: Send + 'static> OutHandler for KillSwitchHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }
}
