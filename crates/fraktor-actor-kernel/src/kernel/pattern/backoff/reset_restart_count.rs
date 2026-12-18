// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Internal timer message resetting the restart counter if unchanged.

use crate::kernel::actor::dead_letter::DeadLetterSuppression;

/// Mirrors `org.apache.pekko.pattern.BackoffSupervisor.ResetRestartCount`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ResetRestartCount {
  pub(crate) current: u32,
}

impl DeadLetterSuppression for ResetRestartCount {}
