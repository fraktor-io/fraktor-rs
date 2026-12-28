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

use core::{error::Error, fmt};

use super::MemberStatus;

/// A member cannot go from one status to the other (`Member.scala:98`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct InvalidStatusTransitionError {
  from: MemberStatus,
  to: MemberStatus,
}

impl InvalidStatusTransitionError {
  pub(super) const fn new(from: MemberStatus, to: MemberStatus) -> Self {
    Self { from, to }
  }

  /// The status that the member has.
  pub const fn from(&self) -> MemberStatus {
    self.from
  }

  /// The status that was asked for.
  pub const fn to(&self) -> MemberStatus {
    self.to
  }
}

impl fmt::Display for InvalidStatusTransitionError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "Invalid member status transition [ {:?} -> {:?}]", self.from, self.to)
  }
}

impl Error for InvalidStatusTransitionError {}
