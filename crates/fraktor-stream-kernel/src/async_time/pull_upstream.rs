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

//! Out handler of the linear timed stages: demand goes straight upstream (`onPull = pull(in)`).

use super::protocol_failure;
use crate::kernel::{
  error::StreamError,
  shape::InletId,
  stage::{OutHandler, StageContext},
};

/// Pulls the stage's single inlet on every downstream pull.
pub(crate) struct PullUpstream;

impl OutHandler for PullUpstream {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(protocol_failure)
  }
}
