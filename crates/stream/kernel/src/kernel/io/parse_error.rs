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

//! Why a parse step did not produce a result (`NeedMoreData` or another exception).

use crate::kernel::{error::StreamError, io::NeedMoreData};

/// The failure of one parse step.
#[derive(Debug)]
pub enum ParseError {
  /// More bytes are needed; the stage pulls or reports truncation.
  NeedMoreData,
  /// The step failed; the stage fails with this error.
  Failed(StreamError),
}

impl From<NeedMoreData> for ParseError {
  fn from(_: NeedMoreData) -> Self {
    Self::NeedMoreData
  }
}

impl From<StreamError> for ParseError {
  fn from(error: StreamError) -> Self {
    Self::Failed(error)
  }
}
