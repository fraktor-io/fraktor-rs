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

//! Where a selection starts.

use super::AddressMatch;

/// The anchor of a selection at an address (`RemoteActorRefProvider.scala:524-541`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RootGuardianRoute {
  /// The root guardian of this system.
  RootGuardian,
  /// A remote reference to the root of the other system.
  Remote,
  /// A reference that stands for no actor. An error tells why.
  Empty,
}

impl RootGuardianRoute {
  /// Finds the anchor for an address.
  #[must_use]
  pub const fn decide(address: AddressMatch) -> Self {
    match address {
      | AddressMatch::Own => Self::RootGuardian,
      | AddressMatch::Reachable => Self::Remote,
      | AddressMatch::Refused => Self::Empty,
    }
  }
}
