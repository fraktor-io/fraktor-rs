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

use std::{error::Error, fmt};

use crate::testconductor::barrier::BarrierData;

/// The deadline of a barrier has passed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BarrierTimeoutError {
  /// The state of the coordinator.
  pub data: BarrierData,
}

impl fmt::Display for BarrierTimeoutError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "timeout while waiting for barrier '{}'", self.data.barrier)
  }
}

impl Error for BarrierTimeoutError {}
