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

use std::time::Duration;

/// A client waits at the barrier `name`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnterBarrier {
  /// The barrier.
  pub name: String,
  /// How long the client waits, or `None` for
  /// [`barrier_timeout`](crate::testconductor::TestConductorSettings::barrier_timeout).
  pub timeout: Option<Duration>,
}
