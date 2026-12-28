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

//! The kinds of system message on the wire (`SystemMessageFormats.proto:26-37`,
//! `SystemMessageSerializer.scala:31-98,104-153`).

/// A `SystemMessageFormats.SystemMessage.Type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SystemMessageTag {
  /// `CREATE = 0`.
  Create,
  /// `RECREATE = 1`.
  Recreate,
  /// `SUSPEND = 2`.
  Suspend,
  /// `RESUME = 3`.
  Resume,
  /// `TERMINATE = 4`.
  Terminate,
  /// `SUPERVISE = 5`.
  Supervise,
  /// `WATCH = 6`.
  Watch,
  /// `UNWATCH = 7`.
  Unwatch,
  /// `FAILED = 8`.
  Failed,
  /// `DEATHWATCH_NOTIFICATION = 9`.
  DeathWatchNotification,
}

impl SystemMessageTag {
  /// The tag with the wire number `raw`; `None` outside `0..=9`.
  #[must_use]
  pub const fn from_wire(raw: u64) -> Option<Self> {
    match raw {
      | 0 => Some(Self::Create),
      | 1 => Some(Self::Recreate),
      | 2 => Some(Self::Suspend),
      | 3 => Some(Self::Resume),
      | 4 => Some(Self::Terminate),
      | 5 => Some(Self::Supervise),
      | 6 => Some(Self::Watch),
      | 7 => Some(Self::Unwatch),
      | 8 => Some(Self::Failed),
      | 9 => Some(Self::DeathWatchNotification),
      | _ => None,
    }
  }

  /// The wire number of the tag.
  #[must_use]
  pub const fn to_wire(self) -> u64 {
    match self {
      | Self::Create => 0,
      | Self::Recreate => 1,
      | Self::Suspend => 2,
      | Self::Resume => 3,
      | Self::Terminate => 4,
      | Self::Supervise => 5,
      | Self::Watch => 6,
      | Self::Unwatch => 7,
      | Self::Failed => 8,
      | Self::DeathWatchNotification => 9,
    }
  }
}
