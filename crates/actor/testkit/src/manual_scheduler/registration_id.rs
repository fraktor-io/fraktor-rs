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

//! The identifier one registration carries for as long as it lives.

/// Identifies one registration in a scheduler's table.
///
/// Each call to `schedule` or `schedule_once` takes the next value, so two
/// registrations of the same callback never share an identifier. The value is
/// internal: a test reaches a registration through the [`ManualSchedulerTask`]
/// that scheduling returned.
///
/// [`ManualSchedulerTask`]: super::ManualSchedulerTask
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Default)]
pub(crate) struct RegistrationId(u64);

impl RegistrationId {
  /// Returns the identifier that follows `self`.
  pub(crate) const fn next(self) -> Self {
    Self(self.0 + 1)
  }
}
