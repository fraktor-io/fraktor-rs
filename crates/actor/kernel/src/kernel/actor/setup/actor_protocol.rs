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

//! Typed URI protocol scheme for actor system addresses.

use core::fmt;

#[cfg(test)]
#[path = "actor_protocol_test.rs"]
mod tests;

/// The URI protocol scheme used for actor system addresses.
///
/// Defaults to [`ActorProtocol::Fraktor`] (`"fraktor"`, producing `fraktor://...` URIs),
/// an owner-approved divergence from Apache Pekko v2.0.0
/// (`docs/pekko-differences/2109-fraktor-uri-default.yaml`).
/// Select [`ActorProtocol::Pekko`] (`"pekko"`, producing `pekko://...` URIs) when Apache Pekko
/// v2.0.0 compatibility or interoperability is required.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ActorProtocol {
  /// The default `fraktor://` URI scheme.
  #[default]
  Fraktor,
  /// The Apache Pekko v2.0.0 compatible `pekko://` URI scheme.
  Pekko,
}

impl ActorProtocol {
  /// Returns the URI scheme string (`"fraktor"` or `"pekko"`).
  #[must_use]
  pub const fn as_str(self) -> &'static str {
    match self {
      | Self::Fraktor => "fraktor",
      | Self::Pekko => "pekko",
    }
  }
}

impl AsRef<str> for ActorProtocol {
  fn as_ref(&self) -> &str {
    self.as_str()
  }
}

impl fmt::Display for ActorProtocol {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.as_str())
  }
}
