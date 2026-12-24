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

//! Shared inlet-pull helper for fan-out substream stages (`StreamOfStreams.scala`).

use crate::kernel::{error::StreamError, shape::InletId, stage::StageContext};

pub(super) fn pull_in(cx: &mut StageContext<'_>, inlet: InletId) -> Result<(), StreamError> {
  if !cx.has_been_pulled(inlet) && !cx.is_closed_in(inlet) {
    cx.pull(inlet).map_err(StreamError::from_protocol)?;
  }
  Ok(())
}
