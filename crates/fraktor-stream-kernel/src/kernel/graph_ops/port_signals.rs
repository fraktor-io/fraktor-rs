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

//! Port signals shared by the junction stages, mapping protocol errors to [`StreamError`].

use alloc::format;

use crate::kernel::{
  error::StreamError,
  shape::{InletId, OutletId},
  stage::StageContext,
};

pub(crate) fn push_element<T: Send + 'static>(
  cx: &mut StageContext<'_>,
  outlet: OutletId,
  element: T,
) -> Result<(), StreamError> {
  cx.push(outlet, element).map_err(|error| StreamError::from_message(format!("push on {outlet:?} failed: {error:?}")))
}

pub(crate) fn pull_inlet(cx: &mut StageContext<'_>, inlet: InletId) -> Result<(), StreamError> {
  cx.pull(inlet).map_err(|error| StreamError::from_message(format!("pull on {inlet:?} failed: {error:?}")))
}

pub(crate) fn try_pull_inlet(cx: &mut StageContext<'_>, inlet: InletId) -> Result<(), StreamError> {
  if cx.is_closed_in(inlet) || cx.has_been_pulled(inlet) {
    return Ok(());
  }
  pull_inlet(cx, inlet)
}

pub(crate) fn upstream_pulled(cx: &StageContext<'_>, inlet: InletId) -> bool {
  cx.is_closed_in(inlet) || cx.has_been_pulled(inlet)
}

pub(crate) fn cancel_stage(cx: &mut StageContext<'_>, cause: Option<StreamError>) {
  match cause {
    | Some(error) => cx.fail_stage(error),
    | None => cx.complete_stage(),
  }
}
