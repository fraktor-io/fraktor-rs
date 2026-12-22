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

/// Identifies the clock snapshot used to calculate an executor deadline.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in super::super) struct ClockGeneration(u64);

impl ClockGeneration {
  pub(in super::super) const fn initial() -> Self {
    Self(0)
  }

  pub(in super::super) fn advance(&mut self) {
    self.0 = self.0.wrapping_add(1);
  }
}
